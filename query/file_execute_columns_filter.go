package query

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

type directFileIndexStats struct {
	rows         uint64
	rechecks     uint64
	certificates uint64
	lookups      int
	postingPages int
	chunks       int
	bounded      bool
}

// runDirectFileIndexedCount recognizes COUNT(*) over a predicate whose entire
// truth set is covered by persistent exact indexes.
func (p *plan) runDirectFileIndexedCount(
	snapshot *durable.Snapshot,
	e *Exec,
	memoryBytes int64,
) (directFileIndexStats, bool, error) {
	if err := e.Workspace.checkCanceled(); err != nil {
		return directFileIndexStats{}, true, err
	}
	if p.where == nil || p.grouped || !p.singleRow || p.requiresSQLDomainScan() {
		return directFileIndexStats{}, false, nil
	}
	for _, column := range p.columns {
		if column.agg != aggCount || column.value >= 0 {
			return directFileIndexStats{}, false, nil
		}
	}
	if p.hasLimit && p.limit == 0 {
		return directFileIndexStats{}, true, prepareResult(&e.Result, p, 0)
	}
	masks, rechecks, certificates, postingPages, exact, err :=
		p.fileExactCandidateMasksBoundedWithStats(
			snapshot, &e.file.index, &e.Workspace, memoryBytes,
			e.Options.TableStats,
		)
	if err != nil {
		return directFileIndexStats{
			rechecks: rechecks, certificates: certificates,
			postingPages: postingPages, bounded: true,
		}, true, err
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return directFileIndexStats{
			rechecks: rechecks, certificates: certificates,
			postingPages: postingPages, bounded: true,
		}, true, err
	}
	if !exact {
		return directFileIndexStats{}, false, nil
	}
	var rows uint64
	chunks := 0
	for i, mask := range masks {
		if err := cancellationCheckpoint(e.Options.Cancel, i); err != nil {
			return directFileIndexStats{
				rows: rows, rechecks: rechecks, certificates: certificates,
				lookups: e.Workspace.storeIndexProbes, postingPages: postingPages,
				chunks: chunks, bounded: true,
			}, true, err
		}
		count := bits.OnesCount64(mask.Bits)
		if count == 0 {
			continue
		}
		rows += uint64(count)
		chunks++
	}
	if rows > uint64(^uint(0)>>1) {
		return directFileIndexStats{
			rows: rows, rechecks: rechecks, certificates: certificates,
			lookups: e.Workspace.storeIndexProbes, postingPages: postingPages,
			chunks: chunks, bounded: true,
		}, true, store.ErrTooLarge
	}
	e.file.accs = resize(e.file.accs, len(p.columns))
	resetAggs(e.file.accs)
	for i := range e.file.accs {
		e.file.accs[i].count = int(rows)
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return directFileIndexStats{
			rows: rows, rechecks: rechecks, certificates: certificates,
			lookups: e.Workspace.storeIndexProbes, postingPages: postingPages,
			chunks: chunks, bounded: true,
		}, true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
		return directFileIndexStats{
			rows: rows, rechecks: rechecks, certificates: certificates,
			lookups: e.Workspace.storeIndexProbes, postingPages: postingPages,
			chunks: chunks, bounded: true,
		}, true, err
	}
	return directFileIndexStats{
		rows: rows, rechecks: rechecks, certificates: certificates,
		lookups: e.Workspace.storeIndexProbes, postingPages: postingPages,
		chunks: chunks, bounded: true,
	}, true, nil
}

// runDirectFileAggregate recognizes unfiltered COUNT(*).
func (p *plan) runDirectFileAggregate(
	snapshot *durable.Snapshot,
	e *Exec,
) (coveringColumns int, handled bool, err error) {
	if err := e.Workspace.checkCanceled(); err != nil {
		return 0, true, err
	}
	if p.where != nil || p.grouped || !p.singleRow {
		return 0, false, nil
	}
	if p.hasLimit && p.limit == 0 {
		return 0, true, prepareResult(&e.Result, p, 0)
	}
	for _, column := range p.columns {
		if column.agg != aggCount || column.value >= 0 {
			return 0, false, nil
		}
	}
	if snapshot.Len() > uint64(^uint(0)>>1) {
		return 0, true, store.ErrTooLarge
	}
	e.file.accs = resize(e.file.accs, len(p.columns))
	resetAggs(e.file.accs)
	for resultColumn := range p.columns {
		e.file.accs[resultColumn].count = int(snapshot.Len())
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return 0, true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
		return 0, true, err
	}
	return 0, true, nil
}

func durableIntegerOrder(op Op) (durable.IntegerOrder, bool) {
	switch op {
	case Lt:
		return durable.IntegerLess, true
	case Le:
		return durable.IntegerLessEqual, true
	case Gt:
		return durable.IntegerGreater, true
	case Ge:
		return durable.IntegerGreaterEqual, true
	default:
		return 0, false
	}
}

func (e *Exec) packedFilterReader(snapshot *durable.Snapshot) (*tableaccess.DurableReader, tableaccess.PackedFilterReader) {
	if len(e.file.spans) < 1 {
		e.file.spans = resize(e.file.spans, 1)
	}
	r := e.file.spans[0]
	if r == nil {
		r = &fileSpanReader{reader: tableaccess.NewDurableReader(nil), resume: make(chan bool, 1)}
		r.sink = r.reduce
		e.file.spans[0] = r
	}
	r.reader.Reset(snapshot)
	return r.reader, r.reader
}

// tryRunFastColumnFilterPacked executes single-column COUNT(*) predicates
// (eq, ordered int64, half-open int64 interval) and unfiltered int64 MIN/MAX
// directly via tableaccess.PackedFilterReader without unpacking ColumnBlocks.
// When unsupported, canceled, or ineligible, the caller falls through to the
// unified batched ColumnBlock executor (which runs the SIMD fallback).
func (p *plan) tryRunFastColumnFilterPacked(
	snapshot *durable.Snapshot,
	e *Exec,
	stats ExecStats,
) (ExecStats, bool, error) {
	if snapshot.TypedTupleSchema() != nil {
		return stats, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return stats, true, err
	}
	if e.Options.Cancel != nil || p.grouped || !p.singleRow {
		return stats, false, nil
	}
	if path, ok := p.scalarIntegerExtremaPath(); ok {
		if p.hasLimit && p.limit == 0 {
			return stats, true, prepareResult(&e.Result, p, 0)
		}
		if snapshot.Len() > uint64(^uint(0)>>1) {
			return stats, true, store.ErrTooLarge
		}
		filter, err := e.file.tokenIntegerExtremaFilterFor(path.indexPath())
		if err != nil {
			return stats, true, err
		}
		dr, pr := e.packedFilterReader(snapshot)
		res, err := pr.IntegerExtrema(filter)
		dr.Reset(nil)
		if err != nil {
			return stats, true, err
		}
		if !res.Supported {
			return stats, false, nil
		}
		if res.Scanned != int(snapshot.Len()) {
			return stats, true, fmt.Errorf(
				"query: durable integer extrema returned invalid progress: scanned=%d rows=%d",
				res.Scanned, snapshot.Len(),
			)
		}
		e.file.accs = resize(e.file.accs, len(p.columns))
		resetAggs(e.file.accs)
		for i, col := range p.columns {
			if !res.Found {
				continue
			}
			if err := e.file.accs[i].lease.reserve(&e.Workspace.aggregateBudget, aggregateAccBaseBytes); err != nil {
				return stats, true, err
			}
			v := res.Min
			if col.agg == aggMax {
				v = res.Max
			}
			e.file.accs[i].flags = aggFlagInlineExtreme
			e.file.accs[i].smallCoeff = v
			e.file.accs[i].numN = 1
		}
		if err := prepareResult(&e.Result, p, 1); err != nil {
			return stats, true, err
		}
		if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
			return stats, true, err
		}
		stats.Workers = 1
		stats.RowsScanned = uint64(res.Scanned)
		stats.CoveringColumns = 1
		return stats, true, nil
	}
	if path, lower, upper, upperUnbounded, ok := p.scalarCountIntegerIntervalPath(); ok {
		storagePath := path.indexPath()
		if storagePath == "" || storagePath == "/" {
			return stats, false, nil
		}
		if p.hasLimit && p.limit == 0 {
			return stats, true, prepareResult(&e.Result, p, 0)
		}
		if snapshot.Len() > uint64(^uint(0)>>1) {
			return stats, true, store.ErrTooLarge
		}
		filter, err := e.file.tokenIntegerIntervalFilterFor(storagePath, durable.IntegerInterval{
			Lower: lower, Upper: upper, UpperUnbounded: upperUnbounded,
		})
		if err != nil {
			return stats, true, err
		}
		dr, pr := e.packedFilterReader(snapshot)
		res, err := pr.CountIntegerInterval(filter)
		dr.Reset(nil)
		if err != nil {
			return stats, true, err
		}
		if !res.Supported {
			return stats, false, nil
		}
		if res.Scanned != int(snapshot.Len()) || res.Matched < 0 || res.Matched > res.Scanned {
			return stats, true, fmt.Errorf(
				"query: durable integer interval filter returned invalid progress: scanned=%d matched=%d rows=%d",
				res.Scanned, res.Matched, snapshot.Len(),
			)
		}
		return p.finishPackedCount(e, stats, res)
	}
	if path, lit, queryOp, ok := p.scalarCountIntegerOrderPath(); ok {
		op, ok := durableIntegerOrder(queryOp)
		if !ok {
			return stats, false, nil
		}
		storagePath := path.indexPath()
		if storagePath == "" || storagePath == "/" {
			return stats, false, nil
		}
		if p.hasLimit && p.limit == 0 {
			return stats, true, prepareResult(&e.Result, p, 0)
		}
		if snapshot.Len() > uint64(^uint(0)>>1) {
			return stats, true, store.ErrTooLarge
		}
		filter, err := e.file.tokenIntegerOrderFilterFor(storagePath, lit.ival, op)
		if err != nil {
			return stats, true, err
		}
		dr, pr := e.packedFilterReader(snapshot)
		res, err := pr.CountIntegerOrder(filter)
		dr.Reset(nil)
		if err != nil {
			return stats, true, err
		}
		if !res.Supported {
			return stats, false, nil
		}
		if res.Scanned != int(snapshot.Len()) || res.Matched < 0 || res.Matched > res.Scanned {
			return stats, true, fmt.Errorf(
				"query: durable integer filter returned invalid progress: scanned=%d matched=%d rows=%d",
				res.Scanned, res.Matched, snapshot.Len(),
			)
		}
		return p.finishPackedCount(e, stats, res)
	}
	if path, lit, ok := p.scalarCountEqualityPath(); ok &&
		(lit.kind == kindString || lit.kind == kindBool || lit.kind == kindNumber) {
		if p.hasLimit && p.limit == 0 {
			return stats, true, prepareResult(&e.Result, p, 0)
		}
		if snapshot.Len() > uint64(^uint(0)>>1) {
			return stats, true, store.ErrTooLarge
		}
		filter, err := e.file.tokenEqFilterFor(path.indexPath(), p.where.needle.Src)
		if err != nil {
			return stats, true, err
		}
		dr, pr := e.packedFilterReader(snapshot)
		res, err := pr.CountEq(filter)
		dr.Reset(nil)
		if err != nil {
			return stats, true, err
		}
		if !res.Supported {
			return stats, false, nil
		}
		if res.Scanned != int(snapshot.Len()) || res.Fallback < 0 || res.Fallback > res.Scanned ||
			res.Matched < 0 || res.Matched > res.Scanned {
			return stats, true, fmt.Errorf(
				"query: durable token filter returned invalid progress: scanned=%d fallback=%d matched=%d rows=%d",
				res.Scanned, res.Fallback, res.Matched, snapshot.Len(),
			)
		}
		return p.finishPackedCount(e, stats, res)
	}
	return stats, false, nil
}

func (p *plan) finishPackedCount(e *Exec, stats ExecStats, res tableaccess.PackedFilterResult) (ExecStats, bool, error) {
	e.file.accs = resize(e.file.accs, len(p.columns))
	resetAggs(e.file.accs)
	for i := range e.file.accs {
		e.file.accs[i].count = res.Matched
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return stats, true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
		return stats, true, err
	}
	stats.Workers = 1
	stats.RowsScanned = uint64(res.Scanned)
	stats.TokenFilterRows = uint64(res.Scanned - res.Fallback)
	stats.TokenFilterFallbackRows = uint64(res.Fallback)
	return stats, true, nil
}

type fastColumnFilterKind uint8

const (
	fastFilterNone fastColumnFilterKind = iota
	fastFilterEq
	fastFilterOrder
	fastFilterInterval
	fastFilterExtrema
)

type fastColumnFilterPlan struct {
	kind           fastColumnFilterKind
	col            int // index in fileColumns.wanted
	op             Op
	lit            scalar
	needle         []byte
	lower          int64
	upper          int64
	upperUnbounded bool
	hasMin         bool
	hasMax         bool
}

func (p *plan) fastColumnFilter(c *fileColumns) (fastColumnFilterPlan, bool) {
	if p == nil || p.grouped || !p.singleRow || len(p.joins) != 0 || len(p.marks) != 0 ||
		p.runtimeSQLPaths || p.requiresSQLDomainScan() || len(p.columns) == 0 || (p.hasLimit && p.limit == 0) {
		return fastColumnFilterPlan{}, false
	}
	if p.where == nil {
		path, ok := p.scalarIntegerExtremaPath()
		if !ok {
			return fastColumnFilterPlan{}, false
		}
		target := path.indexPath()
		col := slicesIndexString(c.paths, target)
		if col < 0 {
			return fastColumnFilterPlan{}, false
		}
		var hasMin, hasMax bool
		for _, pc := range p.columns {
			if pc.agg == aggMin {
				hasMin = true
			} else if pc.agg == aggMax {
				hasMax = true
			}
		}
		return fastColumnFilterPlan{
			kind:   fastFilterExtrema,
			col:    col,
			hasMin: hasMin,
			hasMax: hasMax,
		}, true
	}
	if path, lower, upper, upperUnbounded, ok := p.scalarCountIntegerIntervalPath(); ok {
		col := slicesIndexString(c.paths, path.indexPath())
		if col < 0 {
			return fastColumnFilterPlan{}, false
		}
		return fastColumnFilterPlan{
			kind:           fastFilterInterval,
			col:            col,
			lower:          lower,
			upper:          upper,
			upperUnbounded: upperUnbounded,
		}, true
	}
	if path, lit, op, ok := p.scalarCountIntegerOrderPath(); ok {
		col := slicesIndexString(c.paths, path.indexPath())
		if col < 0 {
			return fastColumnFilterPlan{}, false
		}
		return fastColumnFilterPlan{
			kind:  fastFilterOrder,
			col:   col,
			op:    op,
			lower: lit.ival,
		}, true
	}
	if path, lit, ok := p.scalarCountEqualityPath(); ok &&
		(lit.kind == kindString || lit.kind == kindBool || lit.kind == kindNumber) {
		col := slicesIndexString(c.paths, path.indexPath())
		if col < 0 {
			return fastColumnFilterPlan{}, false
		}
		return fastColumnFilterPlan{
			kind:   fastFilterEq,
			col:    col,
			op:     Eq,
			lit:    lit,
			needle: p.where.needle.Src,
		}, true
	}
	return fastColumnFilterPlan{}, false
}

func slicesIndexString(xs []string, want string) int {
	for i, s := range xs {
		if s == want {
			return i
		}
	}
	return -1
}

// evalFastColumnEq counts matching rows directly from a ColumnBlock without
// spelling strings, allocating RawValues, or building selection vectors.
// Returns handled=false when the block representation requires the general path.
func evalFastColumnEq(b *storeio.ColumnBlock, lit scalar, needle []byte) (int64, bool) {
	if b.Count == 0 || b.Kind == storeio.ColumnBlockMissing {
		return 0, true
	}
	switch b.Kind {
	case storeio.ColumnBlockInts:
		if lit.kind == kindNumber && lit.isInt {
			return countInt64Order(b.Ints[:b.Count], Eq, lit.ival), true
		}
		if lit.kind != kindNumber {
			return 0, true
		}
		return 0, false
	case storeio.ColumnBlockDict:
		entries := b.Entries
		codes := b.Codes[:b.Count]
		if len(entries) == 0 {
			return 0, true
		}
		if lit.kind == kindString {
			if len(needle) < 2 || needle[0] != '"' || needle[len(needle)-1] != '"' || bytes.IndexByte(needle, '\\') >= 0 {
				return 0, false
			}
		}
		var mask uint64
		var singleCode int64
		matches := 0
		useMask := len(entries) <= 64
		for i, entry := range entries {
			matched := false
			switch lit.kind {
			case kindString:
				if bytes.Equal(entry, needle) {
					matched = true
				} else if len(entry) > 0 && entry[0] == '"' && bytes.IndexByte(entry, '\\') >= 0 {
					return 0, false
				}
			case kindBool:
				matched = bytes.Equal(entry, needle)
			case kindNumber:
				if len(entry) > 0 && (entry[0] == '-' || (entry[0] >= '0' && entry[0] <= '9')) {
					matched = filterterm.CompareValidatedJSONNumbers(entry, needle) == 0
				}
			default:
				return 0, false
			}
			if matched {
				if matches == 0 {
					singleCode = int64(i)
				}
				matches++
				if useMask {
					mask |= uint64(1) << uint(i)
				}
			}
		}
		if matches == 0 {
			return 0, true
		}
		if matches == len(entries) {
			return int64(len(codes)), true
		}
		if matches == 1 {
			return countInt64Order(codes, Eq, singleCode), true
		}
		if useMask {
			var count int64
			for _, c := range codes {
				if uint64(c) < 64 && (mask&(uint64(1)<<uint(c))) != 0 {
					count++
				}
			}
			return count, true
		}
		return 0, false
	case storeio.ColumnBlockDigits:
		if lit.kind != kindString {
			return 0, true
		}
		if len(needle) < 2 || needle[0] != '"' || needle[len(needle)-1] != '"' || bytes.IndexByte(needle, '\\') >= 0 {
			return 0, false
		}
		wantLen := len(b.Prefix) + b.Width + len(b.Suffix)
		if len(needle) != wantLen || !bytes.HasPrefix(needle, b.Prefix) || !bytes.HasSuffix(needle, b.Suffix) {
			return 0, true
		}
		digits := needle[len(b.Prefix) : len(b.Prefix)+b.Width]
		var val int64
		for _, ch := range digits {
			d := ch - '0'
			if d > 9 {
				return 0, true
			}
			if val > (math.MaxInt64-int64(d))/10 {
				return 0, false
			}
			val = val*10 + int64(d)
		}
		return countInt64Order(b.Ints[:b.Count], Eq, val), true
	default:
		return 0, false
	}
}

type fastColumnFilterState struct {
	fp       fastColumnFilterPlan
	sink     tableaccess.Sink
	matched  int64
	scanned  uint64
	batches  uint64
	peakRows int
	found    bool
	minVal   int64
	maxVal   int64
	declined bool
}

func (f *fastColumnFilterState) release() {
	f.fp = fastColumnFilterPlan{}
	f.sink = nil
}

func (f *fastColumnFilterState) reset(fp fastColumnFilterPlan) {
	f.fp = fp
	f.matched, f.scanned, f.batches, f.peakRows = 0, 0, 0, 0
	f.found, f.minVal, f.maxVal, f.declined = false, 0, 0, false
	if f.sink == nil {
		f.sink = f.consume
	}
}

func (f *fastColumnFilterState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		f.declined = true
		return tableaccess.ErrStop
	}
	rows := b.Len()
	if rows == 0 {
		return nil
	}
	fp := f.fp
	block := &blocks[fp.col]
	switch fp.kind {
	case fastFilterEq:
		cnt, ok := evalFastColumnEq(block, fp.lit, fp.needle)
		if !ok {
			f.declined = true
			return tableaccess.ErrStop
		}
		f.matched += cnt
	case fastFilterOrder:
		if block.Count == 0 || block.Kind == storeio.ColumnBlockMissing {
			break
		}
		if block.Kind != storeio.ColumnBlockInts {
			f.declined = true
			return tableaccess.ErrStop
		}
		f.matched += countInt64Order(block.Ints[:block.Count], fp.op, fp.lower)
	case fastFilterInterval:
		if block.Count == 0 || block.Kind == storeio.ColumnBlockMissing {
			break
		}
		if block.Kind != storeio.ColumnBlockInts {
			f.declined = true
			return tableaccess.ErrStop
		}
		f.matched += countInt64Interval(block.Ints[:block.Count], fp.lower, fp.upper, fp.upperUnbounded)
	case fastFilterExtrema:
		if block.Count == 0 || block.Kind == storeio.ColumnBlockMissing {
			break
		}
		if block.Kind != storeio.ColumnBlockInts {
			f.declined = true
			return tableaccess.ErrStop
		}
		vals := block.Ints[:block.Count]
		for lo := 0; lo < len(vals); lo += columnbatch.MaxBatchRows {
			hi := min(lo+columnbatch.MaxBatchRows, len(vals))
			cb := columnbatch.Column{
				Type: columnbatch.TypeInt64,
				Rows: hi - lo,
				I64:  vals[lo:hi],
			}
			bMin, bMax, bCnt := columnbatch.MinMaxInt64(&cb, nil)
			if bCnt == 0 {
				continue
			}
			if !f.found {
				f.minVal, f.maxVal, f.found = bMin, bMax, true
			} else {
				if bMin < f.minVal {
					f.minVal = bMin
				}
				if bMax > f.maxVal {
					f.maxVal = bMax
				}
			}
		}
	}
	f.scanned += uint64(rows)
	f.batches++
	if rows > f.peakRows {
		f.peakRows = rows
	}
	return nil
}

// tryRunFastColumnFilter executes single-column COUNT(*) predicates (eq,
// ordered int64, half-open int64 interval) and unfiltered int64 MIN/MAX
// directly over ColumnBlocks using zero-alloc vectorized kernels. Returns
// handled=false when any block requires the general evaluator.
func (p *plan) tryRunFastColumnFilter(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	if snapshot.TypedTupleSchema() != nil {
		return Result{}, ExecStats{}, false, nil
	}
	fp, ok := p.fastColumnFilter(colPlan)
	if !ok {
		return Result{}, ExecStats{}, false, nil
	}
	if len(e.file.spans) < 1 {
		e.file.spans = resize(e.file.spans, 1)
	}
	r := e.file.spans[0]
	if r == nil {
		r = &fileSpanReader{reader: tableaccess.NewDurableReader(nil), resume: make(chan bool, 1)}
		r.sink = r.reduce
		e.file.spans[0] = r
	}
	f := &e.file.fastFilter
	f.reset(fp)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = skipFilter
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, f.sink)
	r.reader.Reset(nil)
	r.reader.Narrow.Skip = nil
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if f.declined {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	e.file.accs = resize(e.file.accs, len(p.columns))
	resetAggs(e.file.accs)
	if fp.kind == fastFilterExtrema {
		for i, col := range p.columns {
			if !f.found {
				continue
			}
			if err := e.file.accs[i].lease.reserve(&e.Workspace.aggregateBudget, aggregateAccBaseBytes); err != nil {
				return Result{}, ExecStats{}, true, err
			}
			v := f.minVal
			if col.agg == aggMax {
				v = f.maxVal
			}
			e.file.accs[i].flags = aggFlagInlineExtreme
			e.file.accs[i].smallCoeff = v
			e.file.accs[i].numN = 1
		}
		stats.CoveringColumns = 1
	} else {
		for i := range e.file.accs {
			e.file.accs[i].count = int(f.matched)
		}
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	stats.Workers = 1
	stats.RowsScanned = f.scanned
	if skipFilter != nil {
		skipped := skipFilter.Metrics()
		stats.DataSkippedRows = skipped.Rows
		stats.DataSkippedStripes = skipped.Stripes
		e.Options.EngineStats.AddZonemap(skipped.Stripes, 0)
	}
	stats.Batches = f.batches
	stats.PeakBatchRows = f.peakRows
	return e.Result, stats, true, nil
}

func countInt64OrderScalar(vals []int64, op Op, target int64) int64 {
	var count int64
	switch op {
	case Eq:
		for _, v := range vals {
			if v == target {
				count++
			}
		}
	case Ne:
		for _, v := range vals {
			if v != target {
				count++
			}
		}
	case Lt:
		for _, v := range vals {
			if v < target {
				count++
			}
		}
	case Le:
		for _, v := range vals {
			if v <= target {
				count++
			}
		}
	case Gt:
		for _, v := range vals {
			if v > target {
				count++
			}
		}
	case Ge:
		for _, v := range vals {
			if v >= target {
				count++
			}
		}
	}
	return count
}

func countInt64IntervalScalar(vals []int64, lower, upper int64, upperUnbounded bool) int64 {
	if upperUnbounded {
		return countInt64OrderScalar(vals, Ge, lower)
	}
	if lower >= upper {
		return 0
	}
	span := uint64(upper-1) - uint64(lower)
	var count int64
	for _, v := range vals {
		if uint64(v)-uint64(lower) <= span {
			count++
		}
	}
	return count
}
