package query

import (
	"context"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// fileColumns maps a plan's paths to the columns of a scan. It keeps the last
// plan's scan, and workers share it.
type fileColumns struct {
	scan   *tableaccess.Pushdown
	paths  []string // scan's columns
	wanted []string
	values []int  // column of each value path
	nums   []int  // column of each numeric path
	raw    []bool // columns whose raw JSON spelling a predicate reads
}

// columnValues turns columns into a plan's scalars. Each worker has its own.
type columnValues struct {
	raws       [][]vibejson.RawValue // one spelling per row, for each column that needs them
	spelled    []bool                // which columns raws holds for this batch
	text       []byte                // the spellings that raws and scalars point into
	entrySpans [][]byte              // each dictionary entry in text
	rest       []int
}

// columnScan returns the scan that reads every column of p, or nil when p needs
// more of a row than the values of its paths.
func (p *plan) columnScan(c *fileColumns) *tableaccess.Pushdown {
	if len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 ||
		p.requiresSQLDomainScan() || len(p.valuePaths)+len(p.numPaths) == 0 {
		return nil
	}
	c.wanted, c.values, c.nums = c.wanted[:0], c.values[:0], c.nums[:0]
	for i := range p.valuePaths {
		at := c.column(&p.valuePaths[i])
		if at < 0 {
			return nil
		}
		c.values = append(c.values, at)
	}
	for i := range p.numPaths {
		at := c.column(&p.numPaths[i])
		if at < 0 {
			return nil
		}
		c.nums = append(c.nums, at)
	}
	c.raw = resize(c.raw, len(c.wanted))
	clear(c.raw)
	for i, at := range c.values {
		if predicateNeedsRaw(p.where, i) {
			c.raw[at] = true
		}
	}
	same := c.scan != nil && len(c.paths) == len(c.wanted)
	for i := 0; same && i < len(c.paths); i++ {
		same = c.paths[i] == c.wanted[i]
	}
	if same {
		return c.scan
	}
	scan, err := tableaccess.NewColumnScan(c.wanted)
	if err != nil {
		return nil // the document path reads these
	}
	c.scan, c.paths = scan, append(c.paths[:0], c.wanted...)
	return scan
}

func (c *fileColumns) column(path *compiledPath) int {
	pointer := path.indexPath()
	if path.join != joinPathOuter || pointer == "" || pointer == "/" {
		return -1
	}
	for i := range c.wanted {
		if c.wanted[i] == pointer {
			return i
		}
	}
	c.wanted = append(c.wanted, pointer)
	return len(c.wanted) - 1
}

// extract fills ctx with p's values and numbers for one batch of columns, as
// execCtx.extract does for documents. Nothing in ctx points into the batch
// afterwards.
func (c *columnValues) extract(
	ctx *execCtx, p *plan, plan *fileColumns, rows int, blocks []storeio.ColumnBlock, w *Workspace,
) error {
	ctx.s, ctx.rows = nil, rows
	w.text, w.lateText, w.groupKey = w.text[:0], w.lateText[:0], w.groupKey[:0]
	w.raws = resize(w.raws, len(p.valuePaths))
	ctx.values = resize(ctx.values, len(p.valuePaths))
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	c.raws = resize(c.raws, len(blocks))
	c.spelled = resize(c.spelled, len(blocks))
	clear(c.spelled)
	c.reserve(blocks, plan)

	skipped := false
	for phase, cols := range [2][]int{p.filterCols, p.lateCols} {
		text := &w.text
		if phase == 1 {
			text = &w.lateText
		}
		c.rest = c.rest[:0]
		textNeed := 0
		for _, col := range cols {
			b := &blocks[plan.values[col]]
			if b.Kind == storeio.ColumnBlockInts || b.Count == 0 {
				if b.Count != 0 && plan.raw[plan.values[col]] {
					ctx.invalidateDenseCol(col)
					ctx.values[col], c.text = intRawScalars(ctx.values[col], c.text, rows, b)
					continue
				}
				dense, only := p.columnBatchValueColMode(col)
				ctx.invalidateDenseCol(col)
				if dense {
					cb := ctx.ensureCB()
					cb.denseCols = resize(cb.denseCols, len(p.valuePaths))
					d := &cb.denseCols[col]
					d.i64, d.nulls, d.hasNulls = spreadInts(d.i64, d.nulls, rows, b)
					d.rows, d.valid = rows, true
				}
				if dense && only {
					ctx.values[col] = ctx.values[col][:0]
					skipped = true
				} else {
					ctx.values[col] = intScalars(ctx.values[col], rows, b)
				}
				continue
			}
			raws := c.spell(plan.values[col], rows, b)
			w.raws[col] = append(w.raws[col][:0], raws...)
			need, err := escapedTextBytesCancelable(raws, w.cancel)
			if err != nil {
				return err
			}
			textNeed += need
			c.rest = append(c.rest, col)
		}
		if err := ctx.classifyColumns(p, c.rest, text, textNeed, false, w); err != nil {
			return err
		}
	}
	if skipped && p.where != nil && p.where.isColumnBatchShape() &&
		!p.where.canColumnBatchFilter(ctx.denseColsSlice(), 0) {
		for col := range ctx.values {
			d := ctx.denseColsSlice()
			if col < len(d) && d[col].valid && len(ctx.values[col]) == 0 && p.where.referencesCol(col) {
				ctx.values[col] = d[col].materializeScalars(ctx.values[col])
			}
		}
	}
	for i, at := range plan.nums {
		b, n := &blocks[at], &ctx.nums[i]
		if b.Kind == storeio.ColumnBlockInts || b.Count == 0 {
			n.vals = n.vals[:0]
			n.i64, n.nulls, n.hasNulls = spreadInts(n.i64, n.nulls, rows, b)
			n.rows, n.denseInt = rows, true
			continue
		}
		var err error
		if *n, err = numericRawsCancelable(*n, c.spell(at, rows, b), w.cancel); err != nil {
			return err
		}
	}
	return w.checkCanceled()
}

// spreadInts gives every row its integer, 0 for a row without one, and the
// bitmap of those rows.
func spreadInts(dst []int64, nulls []uint64, rows int, b *storeio.ColumnBlock) ([]int64, []uint64, bool) {
	dst = resize(dst, rows)
	if b.Count == rows {
		copy(dst, b.Ints)
		return dst, nulls, false
	}
	nulls = resize(nulls, columnbatch.NullWords(rows))
	if b.Count == 0 {
		clear(dst)
		for i := range nulls {
			nulls[i] = ^uint64(0)
		}
		if tail := uint(rows) & 63; tail != 0 {
			nulls[len(nulls)-1] = 1<<tail - 1
		}
		return dst, nulls, true
	}
	copy(nulls, b.Nulls)
	value := 0
	for word := range nulls {
		at := word << 6
		n := min(rows-at, 64)
		if nulls[word] == 0 {
			value += copy(dst[at:at+n], b.Ints[value:])
			continue
		}
		clear(dst[at : at+n])
		for left := presentBits(nulls[word], n); left != 0; left &= left - 1 {
			dst[at+bits.TrailingZeros64(left)] = b.Ints[value]
			value++
		}
	}
	return dst, nulls, true
}

// presentBits inverts the first n bits of a null word.
func presentBits(nulls uint64, n int) uint64 {
	if n < 64 {
		return ^nulls & (1<<uint(n) - 1)
	}
	return ^nulls
}

func intScalars(dst []scalar, rows int, b *storeio.ColumnBlock) []scalar {
	dst = resize(dst, rows)
	if b.Count == rows {
		for i, v := range b.Ints[:rows] {
			dst[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		}
		return dst
	}
	value := 0
	for i := range dst {
		if b.Count == 0 || b.Nulls[i>>6]>>(uint(i)&63)&1 != 0 {
			dst[i] = scalar{}
			continue
		}
		dst[i] = scalar{kind: kindNumber, isInt: true, ival: b.Ints[value]}
		value++
	}
	return dst
}

// predicateNeedsRaw reports whether pred reads cell.raw of value column col.
func predicateNeedsRaw(pred *compiledPredicate, col int) bool {
	if pred == nil {
		return false
	}
	switch pred.kind {
	case predContains, predJSONExists, predArrayQuant:
		if pred.col == col {
			return true
		}
	}
	for _, kid := range pred.kids {
		if predicateNeedsRaw(kid, col) {
			return true
		}
	}
	return false
}

// intRawScalars fills dst like intScalars and spells each value's JSON text
// into text (pre-sized by reserve so earlier slices stay valid).
func intRawScalars(dst []scalar, text []byte, rows int, b *storeio.ColumnBlock) ([]scalar, []byte) {
	dst = resize(dst, rows)
	value := 0
	for i := range dst {
		if b.Count != rows && b.Nulls[i>>6]>>(uint(i)&63)&1 != 0 {
			dst[i] = scalar{}
			continue
		}
		v := b.Ints[value]
		value++
		start := len(text)
		text = strconv.AppendInt(text, v, 10)
		raw := text[start:len(text):len(text)]
		dst[i] = scalar{kind: kindNumber, isInt: true, ival: v, num: raw, raw: raw}
	}
	return dst, text
}

// reserve sizes text for every spelling of the batch, so that it never moves
// while raws point into it.
func (c *columnValues) reserve(blocks []storeio.ColumnBlock, plan *fileColumns) {
	need := 0
	for i := range blocks {
		b := &blocks[i]
		switch b.Kind {
		case storeio.ColumnBlockInts:
			if i < len(plan.raw) && plan.raw[i] {
				need += b.Count * 20
			}
		case storeio.ColumnBlockDigits:
			need += b.Count * (len(b.Prefix) + b.Width + len(b.Suffix))
		case storeio.ColumnBlockDict:
			for _, entry := range b.Entries {
				need += len(entry)
			}
		}
	}
	c.text = resize(c.text, need)[:0]
}

// spell returns the exact JSON spelling of column at in every row, empty for a
// row without a value. The spellings live in c.text or in the reader's own
// buffers, never in a page.
func (c *columnValues) spell(at, rows int, b *storeio.ColumnBlock) []vibejson.RawValue {
	if c.spelled[at] {
		return c.raws[at]
	}
	raws := resize(c.raws[at], rows)
	dense := raws[rows-b.Count:]
	switch b.Kind {
	case storeio.ColumnBlockDict:
		// Entries belong to a page, so the values share one copy of each.
		c.entrySpans = resize(c.entrySpans, len(b.Entries))
		for i, entry := range b.Entries {
			start := len(c.text)
			c.text = append(c.text, entry...)
			c.entrySpans[i] = c.text[start:len(c.text):len(c.text)]
		}
		for i, code := range b.Codes[:b.Count] {
			dense[i] = vibejson.RawValue{Src: c.entrySpans[code]}
		}
	case storeio.ColumnBlockDigits:
		size := len(b.Prefix) + b.Width + len(b.Suffix)
		for i, v := range b.Ints[:b.Count] {
			start := len(c.text)
			c.text = c.text[:start+size]
			out := c.text[start : start+size : start+size]
			copy(out, b.Prefix)
			for k := len(b.Prefix) + b.Width - 1; k >= len(b.Prefix); k-- {
				out[k] = byte('0' + v%10)
				v /= 10
			}
			copy(out[len(b.Prefix)+b.Width:], b.Suffix)
			dense[i] = vibejson.RawValue{Src: out}
		}
	default:
		for i, span := range b.Spans[:b.Count] {
			dense[i] = vibejson.RawValue{Src: b.Data[span.Start:span.End:span.End]}
		}
	}
	if b.Count != rows {
		// The values sit at the end, so moving them forward never overwrites
		// one that is still to be read.
		value := 0
		for r := range raws {
			if b.Nulls[r>>6]>>(uint(r)&63)&1 != 0 {
				raws[r] = vibejson.RawValue{}
				continue
			}
			raws[r] = dense[value]
			value++
		}
	}
	c.raws[at], c.spelled[at] = raws, true
	return raws
}

// scanSpans cuts the job's key range into spans of about one batch of rows. It
// hands them to m to reduce here and now or, when m is nil, to the workers.
func (pool *filePool) scanSpans(m *fileMerge) {
	if m != nil && pool.job.overlay == nil && pool.job.scanRange == nil &&
		pool.job.skip == nil && pool.job.p.singleRow && !pool.job.p.grouped &&
		pool.job.p.tryRunLateMatAgg(pool, m) {
		return
	}
	job, st := &pool.job, &pool.scan
	st.seq, st.out = 0, fileScanResult{}
	rest := pool.span()
	var err error
	if !job.wholeSpan {
		err = job.snapshot.Spans(&st.spans, rest.Lower, rest.Upper,
			job.opts.batchRows, int(min(job.opts.batchBytes, math.MaxInt)))
	}
	for more := err == nil; more; {
		if err = (*scanContext)(pool).Err(); err != nil {
			break
		}
		slot := &job.slots[st.seq%uint64(len(job.slots))]
		slot.lower = append(slot.lower[:0], rest.Lower...)
		slot.span = tableaccess.Span{Lower: slot.lower, Upper: rest.Upper}
		if more = false; !job.wholeSpan {
			if st.key, more, err = st.spans.Next(st.key); err != nil {
				break
			}
		}
		if more {
			slot.upper = append(slot.upper[:0], st.key...)
			slot.span.Upper, rest.Lower = slot.upper, st.key
		}
		// Ordinals only order rows, so a span need not know how many came
		// before it.
		batch := fileBatch{seq: st.seq, base: st.seq << 32, span: &slot.span}
		if m != nil {
			m.reduceSpan(batch)
		} else {
			// As in publish, nothing can fail between the two sends.
			pool.credits <- struct{}{}
			pool.jobs <- batch
		}
		st.out.batches++
		st.seq++
	}
	st.spans.Close()
	st.out.err = err
}

// A fileSpanReader reads and reduces spans for one worker.
type fileSpanReader struct {
	reader *tableaccess.DurableReader
	values columnValues
	sink   tableaccess.Sink
	cancel cancelContext
	resume chan bool // answers a part with more to come: whether to go on

	// The span in progress.
	job   *fileJob
	pool  *filePool
	merge *fileMerge // consumes on this goroutine, unless nil
	at    int
	w     *Workspace
	docs  *store.Segment
	batch fileBatch
	arena *fileArena
	part  filePartial
	rows  uint64 // rows read before the current batch
}

// cancelContext ends a read whose execution was canceled. It doesn't end one
// whose rows are no longer needed: an earlier span's outcome may depend on it.
type cancelContext struct{ flag *CancelFlag }

func (c *cancelContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *cancelContext) Done() <-chan struct{}       { return nil }
func (c *cancelContext) Value(any) any               { return nil }
func (c *cancelContext) Err() error                  { return cancellationError(c.flag) }

var _ context.Context = (*cancelContext)(nil)

// readSpan reads one span on worker at and folds all its pages into one
// partial, except that a partial that reaches the batch's byte bound is handed
// over first. That goes to m, or through the pool when m is nil.
func (pool *filePool) readSpan(at int, batch fileBatch, m *fileMerge) filePartial {
	job := &pool.job
	r := job.readers[at]
	if r == nil {
		r = &fileSpanReader{reader: tableaccess.NewDurableReader(nil), resume: make(chan bool, 1)}
		r.sink = r.reduce
		job.readers[at] = r
	}
	if job.segments[at] == nil {
		job.segments[at] = new(store.Segment)
	}
	r.pool, r.merge, r.at = pool, m, at
	r.job, r.w, r.docs, r.batch = job, &job.spaces[at], job.segments[at], batch
	r.arena = job.arenas[at].begin(batch.seq<<spanPartBits, pool.dropped.Load())
	r.part = filePartial{seq: batch.seq, reader: r}
	r.rows = 0
	r.cancel.flag = job.cancel
	r.reader.Reset(job.snapshot)
	r.reader.Narrow.Skip = job.skip
	r.reader.MaxBytes = int(min(job.opts.batchBytes, math.MaxInt))
	err := r.reader.Scan(&r.cancel, *batch.span, job.columns, job.opts.batchRows, r.sink)
	part := r.part
	if part.err == nil || part.err == tableaccess.ErrStop {
		part.err = err // nil when the span ended early on purpose
	}
	if part.err == nil && job.p.hasLimit && len(part.rows) > job.p.limit {
		part.trim(job.p)
	}
	r.reader.Reset(nil)
	r.reader.Narrow.Skip = nil
	r.pool, r.merge = nil, nil
	r.job, r.w, r.docs, r.arena, r.batch, r.part = nil, nil, nil, nil, fileBatch{}, filePartial{}
	r.cancel.flag = nil
	return part
}

// reduce folds one batch of the span, columns or documents, into its partial.
func (r *fileSpanReader) reduce(b *tableaccess.RowBatch) error {
	job, w, part := r.job, r.w, &r.part
	part.scanned += uint64(b.Len())
	part.readBytes += int64(b.Bytes())
	p, ctx := job.p, &w.ctx
	var err error
	if blocks := b.Columns(); blocks != nil {
		if job.hasFastSum {
			slot := &job.slots[r.batch.seq%uint64(len(job.slots))]
			handled, fastErr := p.tryReduceFastSum(job.columnPlan, job.fastSum, b.Len(), blocks, part, slot, job.budget)
			if fastErr != nil {
				part.err = fastErr
				return fastErr
			}
			if handled {
				r.rows += uint64(b.Len())
				return nil
			}
		}
		err = r.values.extract(ctx, p, job.columnPlan, b.Len(), blocks, w)
	} else {
		r.docs.Reset()
		if err = ctx.index(b, r.docs, w); err == nil {
			err = ctx.extract(p, nil, w)
		}
	}
	if err != nil {
		return err
	}
	batch := r.batch
	batch.base += r.rows
	r.rows += uint64(b.Len())
	*part = p.reduceFilePartial(
		*part, batch, w, &job.slots[batch.seq%uint64(len(job.slots))], r.arena, job.budget, filePartialDetached)
	switch {
	case part.err != nil:
		return part.err
	case part.bytes >= job.opts.batchBytes && len(part.rows)+len(part.groups) != 0:
		return r.handOver(part)
	case !p.hasLimit || p.grouped || p.singleRow:
	case (len(p.order) == 0 || job.orderedLimit) && part.before+len(part.rows) >= p.limit:
		return tableaccess.ErrStop
	case len(part.rows) > unorderedTrimThreshold(p.limit):
		part.trim(p)
	}
	return nil
}

// handOver passes on what the span has so far and empties part for the rest. It
// returns ErrStop when the rest isn't needed.
func (r *fileSpanReader) handOver(part *filePartial) error {
	full := *part
	full.more = true
	goOn := false
	if m := r.merge; m != nil {
		m.consume(full)
		goOn = m.err == nil && !m.done
	} else {
		r.pool.partials <- full
		goOn = <-r.resume
	}
	*part = filePartial{seq: full.seq, reader: r, before: full.before + len(full.rows), at: full.at + 1}
	if !goOn {
		return tableaccess.ErrStop
	}
	// The consumer keeps the rows it was given, so the rest needs new storage.
	r.arena = r.job.arenas[r.at].begin(part.key(), r.pool.dropped.Load())
	return nil
}

// trim keeps the partial's first rows under ORDER BY, up to the limit.
func (part *filePartial) trim(p *plan) {
	slices.SortFunc(part.rows, func(a, b fileRow) int { return p.compareFileRows(a, b) })
	clear(part.rows[p.limit:])
	part.rows = part.rows[:p.limit]
	part.bytes = estimateRows(part.rows)
}
