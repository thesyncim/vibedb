package query

import (
	"math"
	"reflect"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const (
	// The native lane is intentionally a small prefix. A leaf with more
	// shapes, or a selected scalar whose spelling exceeds this scratch, safely
	// declines to the generic reader and does not inflate a cold RF3 read.
	fileProjectionShapeBudget = 16
	fileProjectionValueBytes  = 4 << 10
)

// resizeFileProjection clears every element that will be outside the next
// logical view. Projection fields and cells can borrow page or text storage,
// so retaining a stale tail across a plan change would pin data the storage
// callback has already released.
func resizeFileProjection[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	full := s[:cap(s)]
	clear(full[n:])
	return full[:n]
}

// fileProjectionMetadataBytes charges the actual caller-owned projection
// capacities. The storage wrapper never allocates replacement shape, stream,
// or field slices, so these bytes have to be admitted before any of them grow.
func fileProjectionMetadataBytes(
	shapeSeenCap, shapeWorkCap, streamCap, fieldCap, cellCap, pathCap,
	ordinalCap, outputMapCap, scalarCap, slotCap int,
) int64 {
	if shapeSeenCap < 0 || shapeWorkCap < 0 || streamCap < 0 ||
		fieldCap < 0 || cellCap < 0 || pathCap < 0 || ordinalCap < 0 ||
		outputMapCap < 0 || scalarCap < 0 || slotCap < 0 {
		return math.MaxInt64
	}
	bytes := saturatedProduct(
		int64(shapeSeenCap), int64(wordBytes),
	)
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(shapeWorkCap), int64(reflect.TypeFor[storeio.UnifiedProjectionShapeWorkspace]().Size()),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(streamCap), int64(reflect.TypeFor[storeio.UnifiedProjectionStreamWorkspace]().Size()),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(fieldCap), int64(reflect.TypeFor[storeio.UnifiedProjectionField]().Size()),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(cellCap), int64(reflect.TypeFor[Cell]().Size()),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(pathCap), int64(stringBytes),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(ordinalCap), int64(wordBytes),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(outputMapCap), int64(wordBytes),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(scalarCap), int64(scalarStructBytes),
	))
	return saturatedBytes(bytes, saturatedProduct(
		int64(slotCap), int64(sliceBytes),
	))
}

func fileProjectionFilterPathBytes(path string) int64 {
	// NewProjectionFilter copies the encoded path once for SetPath, then the
	// resolver retains decoded path bytes and a segment table. Account the
	// temporary encoded copy as well as conservative append capacities for the
	// retained resolver slices before the filter is constructed.
	pathCap := max(8, len(path)*2)
	segments := 1
	for i := 1; i < len(path); i++ {
		if path[i] == '/' {
			segments++
		}
	}
	segmentCap := max(1, segments*2)
	bytes := saturatedProduct(int64(len(path)), 2)
	bytes = saturatedBytes(bytes, int64(pathCap))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(segmentCap), 8,
	))
	return bytes
}

func (p *plan) fileProjectionFilterBytesForRange(
	span *FileRangeSource,
	ordered bool,
) int64 {
	fieldCount, ok := p.fileProjectionFieldCount(span, ordered)
	if !ok {
		return math.MaxInt64
	}
	bytes := int64(reflect.TypeFor[durable.ProjectionFilter]().Size())
	bytes = saturatedBytes(bytes, int64(reflect.TypeFor[storeio.UnifiedProjectionFilter]().Size()))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(fieldCount), int64(reflect.TypeFor[storeio.UnifiedHoleResolver]().Size()),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(fieldCount), int64(stringBytes),
	))
	bytes = saturatedBytes(bytes, saturatedProduct(
		int64(fieldCount), int64(sliceBytes),
	))
	covered, _ := p.fileProjectionBase(span, ordered)
	add := func(ordinal int) {
		if ordinal < 0 || ordinal >= len(p.valuePaths) {
			bytes = math.MaxInt64
			return
		}
		bytes = saturatedBytes(bytes, fileProjectionFilterPathBytes(
			p.valuePaths[ordinal].indexPath(),
		))
	}
	if !covered {
		for _, ordinal := range p.filterCols {
			add(ordinal)
		}
	}
	for source, column := range p.columns {
		seen := false
		if !covered {
			for _, previous := range p.filterCols {
				if previous == column.value {
					seen = true
					break
				}
			}
		}
		if !seen {
			for previous := 0; previous < source; previous++ {
				if p.columns[previous].value == column.value {
					seen = true
					break
				}
			}
		}
		if !seen {
			add(column.value)
		}
	}
	return bytes
}

func (s *fileSmallScan) projectionSpecMatches(
	p *plan,
	span *FileRangeSource,
	ordered bool,
	fieldCount, filterCount int,
) bool {
	if s.projection == nil || s.projectionPlan != p ||
		len(s.projectionPaths) != fieldCount ||
		len(s.projectionOrdinals) != fieldCount ||
		len(s.projectionOutput) != len(p.columns) ||
		s.projectionFilterCount != filterCount {
		return false
	}
	covered, ok := p.fileProjectionBase(span, ordered)
	if !ok {
		return false
	}
	at := 0
	check := func(ordinal int) bool {
		if at >= fieldCount || ordinal < 0 || ordinal >= len(p.valuePaths) ||
			s.projectionOrdinals[at] != ordinal ||
			s.projectionPaths[at] != p.valuePaths[ordinal].indexPath() {
			return false
		}
		at++
		return true
	}
	if !covered {
		for _, ordinal := range p.filterCols {
			if !check(ordinal) {
				return false
			}
		}
	}
	for column, planColumn := range p.columns {
		duplicate := -1
		for previous := 0; previous < column; previous++ {
			if p.columns[previous].value == planColumn.value {
				duplicate = previous
				break
			}
		}
		if duplicate >= 0 {
			if s.projectionOutput[column] != -duplicate-1 {
				return false
			}
			continue
		}
		field := -1
		for candidate := 0; candidate < at; candidate++ {
			if s.projectionOrdinals[candidate] == planColumn.value {
				field = candidate
				break
			}
		}
		if field < 0 {
			field = at
			if !check(planColumn.value) {
				return false
			}
		}
		if s.projectionOutput[column] != field {
			return false
		}
	}
	return at == fieldCount
}

// ensureFileProjectionWorkspace chooses the largest compact-shape prefix that
// fits the current work budget. A storage implementation may decline a leaf
// with more shapes than this prefix; the query then retries the same snapshot
// range through the generic reader. This keeps a small MemoryBytes target from
// paying for a 256-shape by N-field slab that it cannot use.
func sizeFileProjectionWorkspace(
	fieldCount, scalarCount, outputCount int,
	remaining int64,
	opts normalizedFileOptions,
) (shapeTarget, streamTarget, scratchCap int, ok bool) {
	if fieldCount <= 0 || scalarCount < 0 || outputCount <= 0 || remaining <= 0 {
		return 0, 0, 0, false
	}
	maxInt := int64(^uint(0) >> 1)
	streamWSBytes := int64(reflect.TypeFor[storeio.UnifiedProjectionStreamWorkspace]().Size())
	if int64(fieldCount) > maxInt/streamWSBytes ||
		int64(scalarCount) > maxInt/int64(scalarStructBytes) {
		return 0, 0, 0, false
	}
	perShape := int64(wordBytes) +
		int64(reflect.TypeFor[storeio.UnifiedProjectionShapeWorkspace]().Size()) +
		int64(fieldCount)*streamWSBytes
	if perShape <= 0 {
		return 0, 0, 0, false
	}

	valueCap := min(max(opts.batchBytes, int64(1)), remaining, int64(fileProjectionValueBytes))
	fieldBytes := saturatedProduct(
		int64(fieldCount), int64(reflect.TypeFor[storeio.UnifiedProjectionField]().Size()),
	)
	if fieldBytes >= remaining {
		return 0, 0, 0, false
	}
	shapeCount := min(storeio.UnifiedProjectionMaxShapes, fileProjectionShapeBudget)
	for {
		available := remaining - fieldBytes
		if valueCap >= available {
			if available <= 1 {
				return 0, 0, 0, false
			}
			valueCap = max(int64(1), available/2)
			continue
		}
		available -= valueCap
		if available >= perShape {
			if byBudget := available / perShape; byBudget < int64(shapeCount) {
				shapeCount = int(byBudget)
			}
			break
		}
		if valueCap <= 1 {
			return 0, 0, 0, false
		}
		valueCap /= 2
	}
	if shapeCount <= 0 || int64(shapeCount) > maxInt/int64(fieldCount) {
		return 0, 0, 0, false
	}
	return shapeCount, shapeCount * fieldCount, int(valueCap), true
}

func (s *fileSmallScan) ensureFileProjectionWorkspace(
	fieldCount int,
	scalarCount int,
	outputCount int,
	filterBytes int64,
	opts normalizedFileOptions,
) bool {
	work := s.work.activeHeapWorkBudget()
	shapeTarget, streamTarget, valueTarget, ok := sizeFileProjectionWorkspace(
		fieldCount, scalarCount, outputCount, work.remaining(), opts,
	)
	if !ok {
		return false
	}
	shapeCap := max(cap(s.projectionShapes), shapeTarget)
	shapeWorkCap := max(cap(s.projectionShape), shapeTarget)
	streamCap := max(cap(s.projectionStream), streamTarget)
	fieldCap := max(cap(s.projectionFields), fieldCount)
	cellCap := max(cap(s.cells), outputCount)
	pathCap := max(cap(s.projectionPaths), fieldCount)
	ordinalCap := max(cap(s.projectionOrdinals), fieldCount)
	outputMapCap := max(cap(s.projectionOutput), outputCount)
	scalarCap := max(cap(s.projectionScalars), scalarCount)
	slotCap := max(cap(s.projectionSlots), scalarCount)
	valueCap := max(cap(s.projectionValues), valueTarget)
	metadata := fileProjectionMetadataBytes(
		shapeCap, shapeWorkCap, streamCap, fieldCap, cellCap, pathCap,
		ordinalCap, outputMapCap, scalarCap, slotCap,
	)
	total := saturatedBytes(saturatedBytes(metadata, int64(valueCap)), filterBytes)
	if err := work.admit("durable projected-range workspace", total); err != nil {
		return false
	}
	s.projectionShapes = resizeFileProjection(s.projectionShapes, shapeTarget)
	s.projectionPaths = resizeFileProjection(s.projectionPaths, fieldCount)
	s.projectionShape = resizeFileProjection(s.projectionShape, shapeTarget)
	s.projectionStream = resizeFileProjection(s.projectionStream, streamTarget)
	s.projectionFields = resizeFileProjection(s.projectionFields, fieldCount)
	s.cells = resizeFileProjection(s.cells, outputCount)
	s.projectionOrdinals = resizeFileProjection(s.projectionOrdinals, fieldCount)
	s.projectionOutput = resizeFileProjection(s.projectionOutput, outputCount)
	s.projectionScalars = resizeFileProjection(s.projectionScalars, scalarCount)
	s.projectionSlots = resizeFileProjection(s.projectionSlots, scalarCount)
	if cap(s.projectionValues) < valueTarget {
		s.projectionValues = make([]byte, 0, valueTarget)
	} else {
		s.projectionValues = s.projectionValues[:0]
	}
	return true
}

// tryFileProjected attempts the complete native projected primary range. A
// storage Unsupported result is the only ordinary fallback case: provisional
// cells, result bytes, work budget, and stats are discarded before the raw
// reader retries the same immutable snapshot and bounds. Callback failures,
// cancellation, and result-budget failures are semantic execution errors and
// therefore remain handled by this lane.
func (s *fileSmallScan) fileProjectionCounts(covered bool) (filterCount, scalarCount int, ok bool) {
	if covered {
		return 0, 0, true
	}
	filterCount = len(s.p.filterCols)
	for _, ordinal := range s.p.filterCols {
		if ordinal < 0 || ordinal == int(^uint(0)>>1) {
			return 0, 0, false
		}
		if ordinal+1 > scalarCount {
			scalarCount = ordinal + 1
		}
	}
	return filterCount, scalarCount, true
}

func (s *fileSmallScan) admitProjectionRetainedWork(work *heapWorkBudget) bool {
	// Every retained arena is live even when this execution does not happen to
	// use the corresponding path. Admit their current capacities before sizing
	// the shape slab so the remaining budget describes all native state that can
	// coexist. The per-arena reservations make subsequent row growth charge only
	// the high-water increase.
	retained := int64(cap(s.work.text))
	retained = saturatedBytes(retained, int64(cap(s.work.lateText)))
	retained = saturatedBytes(retained, int64(cap(s.projectionFallback)))
	retained = saturatedBytes(retained, saturatedProduct(
		int64(cap(s.work.eval.entries)),
		int64(reflect.TypeFor[vibejson.IndexEntry]().Size()),
	))
	if retained > work.remaining() {
		return false
	}
	if err := work.admitHighWater(
		"durable projected decoded-text workspace",
		int64(cap(s.work.text)), &s.projectionTextReserved,
	); err != nil {
		return false
	}
	if err := work.admitHighWater(
		"durable projected decoded-text workspace",
		int64(cap(s.work.lateText)), &s.projectionLateTextReserved,
	); err != nil {
		return false
	}
	if err := work.admitHighWater(
		"durable projected fallback workspace",
		int64(cap(s.projectionFallback)), &s.projectionFallbackReserved,
	); err != nil {
		return false
	}
	return work.admitContainmentTape(
		int64(cap(s.work.eval.entries)), &s.work.eval.entriesReserved,
	) == nil
}

func (s *fileSmallScan) growProjectionFallback(work *heapWorkBudget, required int64) ([]byte, error) {
	if required < 0 || required > int64(^uint(0)>>1) {
		return nil, &WorkBudgetError{
			Resource: "durable projected fallback workspace",
			Bytes:    math.MaxInt64,
			Limit:    work.limit,
		}
	}
	target := max(required, int64(cap(s.projectionFallback)))
	if err := work.admitHighWater(
		"durable projected fallback workspace",
		target, &s.projectionFallbackReserved,
	); err != nil {
		return nil, err
	}
	if int64(cap(s.projectionFallback)) >= required {
		return s.projectionFallback[:0], nil
	}
	s.projectionFallback = make([]byte, 0, int(required))
	return s.projectionFallback, nil
}

func (s *fileSmallScan) installProjectionFilter(paths []string, filterBytes int64) bool {
	// The filter constructor is covered by the caller's admission. Publish its
	// byte estimate together with the filter, so a declined replacement cannot
	// corrupt the charge for the previous plan on a later execution.
	filter, err := durable.NewProjectionFilter(paths)
	if err != nil {
		// The path scratch already contains the candidate configuration.
		// Invalidate the old filter rather than pair it with those paths.
		s.projection = nil
		s.projectionPlan = nil
		s.projectionFilter = 0
		return false
	}
	s.projection = filter
	s.projectionPlan = s.p
	s.projectionFilter = filterBytes
	return true
}

func (s *fileSmallScan) rollbackProjectedUnsupported(
	work *heapWorkBudget,
	mark int64,
	stats *ExecStats,
	initialStats ExecStats,
	initialPayload int64,
) {
	// Storage may have called the visitor for a prefix before discovering a
	// later unsupported shape or stream. Those cells are provisional until
	// Supported is true and must be removed before the generic retry.
	s.e.Result.abortResult()
	*stats = initialStats
	s.payload = initialPayload
	clear(s.cells)
	s.cells = s.cells[:0]
	s.work.text = s.work.text[:0]
	s.work.lateText = s.work.lateText[:0]
	s.work.heapWorkTextReserved = 0
	s.projectionTextReserved = 0
	s.projectionLateTextReserved = 0
	work.rollback(mark)
}

func (s *fileSmallScan) prepareProjectedAttempt(
	span *FileRangeSource,
	opts normalizedFileOptions,
	work *heapWorkBudget,
) (fieldCount, filterCount int, covered, ok bool) {
	fieldCount, ok = s.p.fileProjectionFieldCount(span, s.ordered)
	if !ok {
		return 0, 0, false, false
	}
	covered, _ = s.p.fileProjectionBase(span, s.ordered)
	filterCount, scalarCount, ok := s.fileProjectionCounts(covered)
	if !ok {
		return 0, 0, false, false
	}
	// Prepared compilers can refill the same plan object. Validate its complete
	// resolver/mapping configuration before reusing a storage filter.
	replaceFilter := !s.projectionSpecMatches(
		s.p, span, s.ordered, fieldCount, filterCount,
	)
	filterBytes := s.projectionFilter
	if replaceFilter {
		filterBytes = s.p.fileProjectionFilterBytesForRange(span, s.ordered)
	}
	if !s.admitProjectionRetainedWork(work) || !s.ensureFileProjectionWorkspace(
		fieldCount, scalarCount, len(s.p.columns), filterBytes, opts,
	) {
		return 0, 0, false, false
	}
	filterCount, ok = s.p.fileProjectionSpec(
		s.projectionPaths[:0], s.projectionOrdinals[:0],
		s.projectionOutput[:0], span, s.ordered,
	)
	if !ok {
		return 0, 0, false, false
	}
	if replaceFilter && !s.installProjectionFilter(s.projectionPaths[:fieldCount], filterBytes) {
		return 0, 0, false, false
	}
	s.projectionFilterCount = filterCount
	return fieldCount, filterCount, covered, true
}

func (s *fileSmallScan) recordProjectedStats(projected durable.ProjectedRangeResult) {
	s.stats.RowsScanned = uint64(projected.Scanned)
	s.stats.ProjectedRows = uint64(projected.NativeMatched)
	s.stats.Workers = 1
	if projected.Matched > 0 {
		s.stats.Batches = 1
		s.stats.PeakBatchRows = projected.Matched
		s.stats.PeakBatchBytes = int64(cap(s.projectionValues))
		s.stats.BufferedBytes = max(s.stats.BufferedBytes, int64(cap(s.projectionValues)))
	}
}

func (s *fileSmallScan) tryFileProjected(
	snapshot *durable.Snapshot,
	span *FileRangeSource,
	opts normalizedFileOptions,
	stats *ExecStats,
) (handled bool, err error) {
	if snapshot.TypedTupleSchema() != nil {
		return false, nil
	}
	work := s.work.activeHeapWorkBudget()
	mark := work.checkpoint()
	initialStats := *stats
	initialPayload := s.payload
	defer func() {
		if handled {
			return
		}
		work.rollback(mark)
		// Native projection admission is provisional until the storage cursor
		// proves the complete range supported. A generic retry must begin with
		// fresh per-execution high-water markers, even though the warm buffers
		// themselves remain retained for the next attempt.
		s.work.heapWorkTextReserved = 0
		s.work.eval.entriesReserved = 0
		s.projectionTextReserved = 0
		s.projectionLateTextReserved = 0
		s.projectionFallbackReserved = 0
	}()
	fieldCount, filterCount, covered, ok := s.prepareProjectedAttempt(span, opts, work)
	if !ok {
		return false, nil
	}
	var match func(uint64, []storeio.UnifiedProjectionField) (bool, error)
	lastFilterRow := uint64(^uint64(0))
	lastFilterAccepted := false
	if !covered {
		match = func(row uint64, fields []storeio.UnifiedProjectionField) (bool, error) {
			if err := s.classifyProjectedFields(
				fields, 0, filterCount, &s.work.text, &s.projectionTextReserved,
			); err != nil {
				return false, err
			}
			lastFilterRow = row
			lastFilterAccepted = true
			if s.p.where == nil {
				return true, nil
			}
			matched := s.p.where.eval(s.projectionSlots, 0, &s.work.eval)
			if err := s.work.eval.firstError(); err != nil {
				return false, err
			}
			lastFilterAccepted = matched
			return matched, nil
		}
	}
	visit := func(_ uint64, fields []storeio.UnifiedProjectionField) error {
		return s.projectedResultFromFields(&s.e.Result, &s.payload, fields, filterCount)
	}
	fallback := func(row uint64, raw []byte) (bool, error) {
		preserveFilter := !covered && lastFilterRow == row && lastFilterAccepted
		if preserveFilter {
			if err := s.fillProjectedFallbackRange(raw, filterCount, fieldCount); err != nil {
				return false, err
			}
		} else if err := s.fillProjectedFallback(raw); err != nil {
			return false, err
		}
		if !covered && !preserveFilter {
			matched, matchErr := match(row, s.projectionFields[:filterCount])
			if matchErr != nil || !matched {
				return false, matchErr
			}
		}
		if err := s.projectedResultFromFields(
			&s.e.Result, &s.payload, s.projectionFields, filterCount,
		); err != nil {
			return false, err
		}
		return true, nil
	}
	var batch storeio.IntegerProjectionVisitor
	if covered && filterCount == 0 && fieldCount == 1 && len(s.projectionOutput) == 1 && s.projectionOutput[0] == 0 && len(s.p.columns) == 1 {
		batch = s.projectIntegerBlock
	}
	projected, scratch, err := snapshot.FilterProjectedRangeWithIntegerBatch(
		s.projection,
		filterCount, span.lower, span.upper, span.lowerExclusive,
		s.projectionShapes, s.projectionShape, s.projectionStream,
		s.projectionFields, s.projectionValues,
		&s.projectionFallback,
		func(required int64) ([]byte, error) { return s.growProjectionFallback(work, required) },
		s.p.fileStreamLimit(),
		match, visit, fallback, batch,
	)
	s.projectionValues = scratch
	if err != nil {
		return true, err
	}
	if err := s.work.cancel.err(); err != nil {
		return true, err
	}
	if !projected.Supported {
		s.rollbackProjectedUnsupported(work, mark, stats, initialStats, initialPayload)
		return false, nil
	}
	s.recordProjectedStats(projected)
	return true, nil
}

func (s *fileSmallScan) releaseFileProjection() {
	if s == nil {
		return
	}
	clear(s.projectionShapes)
	clear(s.projectionShape)
	clear(s.projectionStream)
	clear(s.projectionFields)
	clear(s.projectionValues)
	clear(s.cells)
	clear(s.projectionOrdinals)
	clear(s.projectionOutput)
	clear(s.projectionScalars)
	clear(s.projectionSlots)
	clear(s.projectionFallback)
	s.projection = nil
	s.projectionPlan = nil
	s.projectionFilter = 0
	s.projectionPaths = nil
	s.projectionShapes = nil
	s.projectionShape = nil
	s.projectionStream = nil
	s.projectionFields = nil
	s.projectionValues = nil
	s.cells = nil
	s.projectionOrdinals = nil
	s.projectionOutput = nil
	s.projectionScalars = nil
	s.projectionSlots = nil
	s.projectionFallback = nil
	s.projectionTextReserved = 0
	s.projectionLateTextReserved = 0
	s.projectionFallbackReserved = 0
}

// projectIntegerBlock charges the same decimal payload as the scalar path.
// A failed budget check replays the block one row at a time to preserve the
// first offending row and the error reported to the caller.
func (s *fileSmallScan) projectIntegerBlock(values [64]int64, n int) (bool, error) {
	if err := s.work.cancel.checkpoint(0); err != nil {
		return false, err
	}
	r := &s.e.Result
	cells := r.Columns[0].Cells
	if cap(cells)-len(cells) < n || r.node.res != nil || r.rootIntermediateActive {
		return false, nil
	}
	var digits int64
	for _, value := range values[:n] {
		digits += int64(intDigits64(value))
		if value < 0 {
			digits++
		}
	}
	next := saturatedBytes(s.payload, digits)
	required, err := r.checkResultBudget(1, r.RowCount+n, next)
	if err != nil {
		return false, nil
	}
	out := cells[len(cells) : len(cells)+n]
	for i, value := range values[:n] {
		out[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(value)}
	}
	r.Columns[0].Cells = cells[:len(cells)+n]
	r.RowCount += n
	r.resultBytesUsed = required
	s.payload = next
	return true, nil
}
