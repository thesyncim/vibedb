package query

import (
	"bytes"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// Late materialization.
//
// A scan used to classify every value path for every scanned row and only then
// apply WHERE. At the selectivity a filter is usually written for that is the
// wrong order by two orders of magnitude: at one percent, ninety-nine of every
// hundred rows had every projected, ordered, and grouped column resolved,
// decoded, and classified purely to be dropped by the next pass.
//
// The plan already distinguishes the columns WHERE reads (filterCols) from the
// ones only the output reads (lateCols), so execution runs in two phases: the
// filter columns are extracted for every scanned row and reduced to a
// selection, and the output columns are then gathered for the survivors alone.
// The gather is the same sparse row-address read an index bound already used,
// so nothing new had to be taught to the storage layer.
//
// Compaction is what lets the second phase stay a plain dense column. Once the
// output columns hold one entry per survivor, the filter columns are gathered
// down onto the same positions and the selection is renumbered to the identity,
// so every consumer downstream — projection, ordering, grouping, aggregation —
// keeps indexing columns by row with no idea a filter ran at all.

// lateGatherRejectShift sets how much of a scan a filter must reject before the
// output columns are gathered for the survivors instead of read in full: one
// eighth, so a selection of up to seven eighths of the scanned rows still
// gathers.
//
// The threshold is this permissive because the premise it was written against
// did not survive measurement. A gather was expected to cost meaningfully more
// per row than the fused sequential column read, which would have put the
// crossover near half; on a 65536-row corpus it does not, because the sparse
// read resolves each row through the same proven shape the sequential one does.
// Segment ns/doc for a one-column projection, by threshold and selectivity:
//
//	selectivity    50%     75%    100%
//	gather ≤1/2    127.7   128.9  132.9   (no gather at any of these)
//	gather ≤7/8    100.4   117.9  131.3
//	gather always   97.7   113.9  129.3
//
// So gathering is never the worse choice, and the only thing the threshold
// still buys is skipping the survivor-address list and the compaction pass for
// a predicate that rejects almost nothing — where they are pure overhead and
// the numbers above are within noise of each other.
const lateGatherRejectShift = 3

// gatherSurvivors reports whether the output columns should be gathered for the
// selected rows rather than read in full. An unfiltered scan never gathers:
// every row survives, so the gather would read the same values through the
// slower address-at-a-time path. Neither does a plan whose output columns are
// all already extracted, where compaction would be a copy that saves no read.
func (p *plan) gatherSurvivors(selected, rows int) bool {
	if p.where == nil || len(p.lateCols)+len(p.numPaths) == 0 {
		return false
	}
	return selected <= rows-rows>>lateGatherRejectShift
}

// truncateEarly applies LIMIT before materialization, for the plans where the
// limit alone decides which rows reach the result. An ordered plan must sort
// every survivor before it knows which ones those are, and a grouped or
// aggregated plan reduces all of them, so both keep the full selection.
func (p *plan) truncateEarly(selected []int) []int {
	if p.grouped || p.singleRow || len(p.order) != 0 || !p.hasLimit {
		return selected
	}
	if len(selected) > p.limit {
		return selected[:p.limit]
	}
	return selected
}

// materialize produces the columns the output reads, either for the surviving
// rows alone or for every scanned row, and returns the selection renumbered
// onto whichever the columns now hold.
func (ctx *execCtx) materialize(p *plan, selected, sourceRows []int, compact bool, w *Workspace) ([]int, error) {
	if !p.gatherSurvivors(len(selected), ctx.rows) {
		if err := ctx.extractValues(p, p.lateCols, sourceRows, compact, &w.lateText, w); err != nil {
			return nil, err
		}
		if err := ctx.extractNums(p, sourceRows, compact, w); err != nil {
			return nil, err
		}
		return selected, nil
	}
	selected = p.truncateEarly(selected)
	// A compacted scan numbers its rows by position in the candidate list, so
	// the survivors have to be translated back to segment ordinals before the
	// storage layer can address them.
	rows := selected
	if compact {
		gathered := resize(w.lateRows, len(selected))
		if w.cancel == nil {
			for i, row := range selected {
				gathered[i] = sourceRows[row]
			}
		} else {
			for i, row := range selected {
				if err := cancellationCheckpoint(w.cancel, i); err != nil {
					return nil, err
				}
				gathered[i] = sourceRows[row]
			}
		}
		w.lateRows = gathered
		rows = gathered
	}
	if err := ctx.extractValues(p, p.lateCols, rows, true, &w.lateText, w); err != nil {
		return nil, err
	}
	if err := ctx.extractNums(p, rows, true, w); err != nil {
		return nil, err
	}
	return ctx.compactOnto(p, selected, w.cancel)
}

// materializeSnapshot is materialize over a heap snapshot, whose rows are
// addressed by stable chunk/slot location rather than by segment ordinal.
func (ctx *execCtx) materializeSnapshot(p *plan, snapshot store.Snapshot, selected []int, compact bool, w *Workspace) ([]int, error) {
	if !p.gatherSurvivors(len(selected), ctx.rows) {
		if err := ctx.extractSnapshotValues(p, snapshot, p.lateCols, w.storeRows, compact, &w.lateText, w); err != nil {
			return nil, err
		}
		if err := ctx.extractSnapshotNums(p, snapshot, w.storeRows, compact, w); err != nil {
			return nil, err
		}
		return selected, nil
	}
	selected = p.truncateEarly(selected)
	rows := w.lateStoreRows[:0]
	if compact {
		if w.cancel == nil {
			for _, row := range selected {
				rows = append(rows, w.storeRows[row])
			}
		} else {
			for i, row := range selected {
				if err := cancellationCheckpoint(w.cancel, i); err != nil {
					return nil, err
				}
				rows = append(rows, w.storeRows[row])
			}
		}
	} else {
		// An uncompacted scan numbered its rows by position in the snapshot's
		// live chunk/slot order, which is exactly the order AppendPointer
		// produced them in and exactly the order the live masks enumerate. The
		// masks are therefore the map from scan ordinal back to address.
		w.liveMasks = snapshot.AppendLiveMasks(w.liveMasks[:0])
		if err := w.checkCanceled(); err != nil {
			return nil, err
		}
		var err error
		rows, err = appendMaskLocations(rows, w.liveMasks, selected, w.cancel)
		if err != nil {
			return nil, err
		}
	}
	w.lateStoreRows = rows
	if err := ctx.extractSnapshotValues(p, snapshot, p.lateCols, rows, true, &w.lateText, w); err != nil {
		return nil, err
	}
	if err := ctx.extractSnapshotNums(p, snapshot, rows, true, w); err != nil {
		return nil, err
	}
	return ctx.compactOnto(p, selected, w.cancel)
}

// compactOnto gathers the filter columns down onto the positions the late
// gather just wrote and renumbers the selection to the identity, so the whole
// column set is dense over the survivors and every downstream consumer keeps
// indexing by row. The gather is in place and safe because the selection is
// ascending, so selected[i] is never below i.
func (ctx *execCtx) compactOnto(
	p *plan,
	selected []int,
	cancel *CancelFlag,
) ([]int, error) {
	denseCols := ctx.denseColsSlice()
	if cancel == nil {
		for _, c := range p.filterCols {
			col := ctx.values[c]
			if len(col) > 0 {
				for i, row := range selected {
					col[i] = col[row]
				}
				ctx.values[c] = col[:len(selected)]
			}
			if c < len(denseCols) && denseCols[c].valid {
				denseCols[c].compactOnto(selected)
			}
		}
		ctx.rows = len(selected)
		for i := range selected {
			selected[i] = i
		}
		return selected, nil
	}
	for _, c := range p.filterCols {
		col := ctx.values[c]
		if len(col) > 0 {
			for i, row := range selected {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return selected, err
				}
				col[i] = col[row]
			}
			ctx.values[c] = col[:len(selected)]
		}
		if c < len(denseCols) && denseCols[c].valid {
			denseCols[c].compactOnto(selected)
		}
	}
	ctx.rows = len(selected)
	for i := range selected {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return selected, err
		}
		selected[i] = i
	}
	return selected, cancellationError(cancel)
}

// appendMaskLocations resolves ascending scan ordinals to stable chunk/slot
// addresses through the mask sequence that enumerated them. It walks each
// mask's set bits forward alongside the ordinals it is asked for, so the whole
// resolution costs one pass over the live universe rather than a popcount
// search per row.
func appendMaskLocations(
	dst []store.Location,
	masks []store.Mask,
	rows []int,
	cancel *CancelFlag,
) ([]store.Location, error) {
	base, next := 0, 0
	if cancel == nil {
		for _, mask := range masks {
			count := bits.OnesCount64(mask.Bits)
			word, ordinal := mask.Bits, base
			for next < len(rows) && rows[next] < base+count {
				for ordinal < rows[next] {
					word &= word - 1
					ordinal++
				}
				dst = append(dst, store.Location{
					Chunk: mask.Chunk,
					Slot:  uint8(bits.TrailingZeros64(word)),
				})
				next++
			}
			base += count
		}
		return dst, nil
	}
	for i, mask := range masks {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return dst, err
		}
		count := bits.OnesCount64(mask.Bits)
		word, ordinal := mask.Bits, base
		for next < len(rows) && rows[next] < base+count {
			if err := cancellationCheckpoint(cancel, next); err != nil {
				return dst, err
			}
			for ordinal < rows[next] {
				word &= word - 1
				ordinal++
			}
			dst = append(dst, store.Location{
				Chunk: mask.Chunk,
				Slot:  uint8(bits.TrailingZeros64(word)),
			})
			next++
		}
		base += count
	}
	return dst, cancellationError(cancel)
}

// extract materializes every value and numeric column for the rows in scope.
// It is the whole-plan form the durable batch executor runs, where a batch has
// already been rebuilt into a throwaway per-worker Segment: nothing there is
// retained across batches for a filter-first split to save reading twice, and
// the batch is sized to fit in cache anyway.
func (ctx *execCtx) extract(p *plan, sourceRows []int, w *Workspace) error {
	gather := sourceRows != nil
	if err := ctx.extractValues(p, p.filterCols, sourceRows, gather, &w.text, w); err != nil {
		return err
	}
	if err := ctx.extractValues(p, p.lateCols, sourceRows, gather, &w.lateText, w); err != nil {
		return err
	}
	return ctx.extractNums(p, sourceRows, gather, w)
}

// extractValues gathers the named value columns and classifies them. Every raw
// value is gathered before any string is classified, which permits one exact
// pre-growth of text: escaped strings then append without moving the views
// produced for earlier columns in the same phase.
func (ctx *execCtx) extractValues(p *plan, cols []int, rows []int, gather bool, text *[]byte, w *Workspace) error {
	w.raws = resize(w.raws, len(p.valuePaths))
	ctx.values = resize(ctx.values, len(p.valuePaths))
	if len(cols) == 0 {
		return nil
	}
	textNeed := 0
	for at, c := range cols {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return err
		}
		raws, err := ctx.rawColumn(w.raws[c][:0], p.valuePaths[c], rows, gather)
		if err != nil {
			return err
		}
		if err := w.checkCanceled(); err != nil {
			return err
		}
		w.raws[c] = raws
		ctx.invalidateDenseCol(c)
		if populateDense, skipScalar := p.columnBatchValueColMode(c); populateDense {
			cb := ctx.ensureCB()
			cb.denseCols = resize(cb.denseCols, len(p.valuePaths))
			d, ok, denseErr := classifyDenseIntColumn(cb.denseCols[c], raws, w.cancel)
			cb.denseCols[c] = d
			if denseErr != nil {
				return denseErr
			}
			if ok && skipScalar {
				ctx.values[c] = ctx.values[c][:0]
				continue
			}
		}
		escaped, err := escapedTextBytesCancelable(raws, w.cancel)
		if err != nil {
			return err
		}
		textNeed += escaped
	}
	return ctx.classifyColumns(p, cols, text, textNeed, true, w)
}

func (ctx *execCtx) extractSnapshotValues(p *plan, snapshot store.Snapshot, cols []int, rows []store.Location, gather bool, text *[]byte, w *Workspace) error {
	w.raws = resize(w.raws, len(p.valuePaths))
	ctx.values = resize(ctx.values, len(p.valuePaths))
	if len(cols) == 0 {
		return nil
	}
	textNeed := 0
	for at, c := range cols {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return err
		}
		var raws []vibejson.RawValue
		var err error
		cp := p.valuePaths[c]
		switch {
		// A single top-level field goes through the fused shape-routed column
		// primitive, in both the dense and the gathered phase, exactly as the
		// Segment backend's rawColumn does. That is not only the faster read:
		// the pointer walk and the field primitive disagree on a document
		// whose root is an array, where a named pointer token is a pointer
		// error and an absent member is simply absent. Routing every
		// extraction of a single field through one primitive is what keeps a
		// query's result — and whether it reports an error at all —
		// independent of how much of the table the planner chose to
		// read, which block pruning and late materialization now both vary.
		case cp.single && gather:
			raws = snapshot.AppendFieldRows(w.raws[c][:0], rows, cp.name, &ctx.cache)
		case cp.single:
			raws = snapshot.AppendField(w.raws[c][:0], cp.name, &ctx.cache)
		case gather:
			raws, err = snapshot.AppendPointerRows(w.raws[c][:0], rows, cp.pointerForStore())
		default:
			raws, err = snapshot.AppendPointer(w.raws[c][:0], cp.pointerForStore())
		}
		if err != nil {
			return err
		}
		if err := w.checkCanceled(); err != nil {
			return err
		}
		w.raws[c] = raws
		escaped, err := escapedTextBytesCancelable(raws, w.cancel)
		if err != nil {
			return err
		}
		textNeed += escaped
	}
	return ctx.classifyColumns(p, cols, text, textNeed, false, w)
}

// escapedTextBytes is the exact decoded-text budget a column needs: only a
// string carrying a backslash decodes into the arena, and its decoding is never
// longer than its source.
func escapedTextBytes(raws []vibejson.RawValue) int {
	need := 0
	for _, r := range raws {
		b := r.Bytes()
		if r.Kind() == document.String && bytes.IndexByte(b, '\\') >= 0 {
			need += len(b)
		}
	}
	return need
}

func escapedTextBytesCancelable(raws []vibejson.RawValue, cancel *CancelFlag) (int, error) {
	if cancel == nil {
		return escapedTextBytes(raws), nil
	}
	need := 0
	for i, r := range raws {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return 0, err
		}
		b := r.Bytes()
		if r.Kind() == document.String && bytes.IndexByte(b, '\\') >= 0 {
			need += len(b)
		}
	}
	if err := cancellationError(cancel); err != nil {
		return 0, err
	}
	return need, nil
}

func (ctx *execCtx) classifyColumns(p *plan, cols []int, text *[]byte, textNeed int, denseReady bool, w *Workspace) error {
	if err := w.joinPairBudget.admitText(textNeed); err != nil {
		return err
	}
	if err := w.admitDecodedText(textNeed); err != nil {
		return err
	}
	if cap(*text) < textNeed {
		*text = make([]byte, 0, growCap(cap(*text), textNeed))
	}
	skippedAny := false
	if w.cancel == nil {
		for _, c := range cols {
			raws := w.raws[c]
			if populateDense, skipScalar := p.columnBatchValueColMode(c); populateDense {
				cb := ctx.ensureCB()
				cb.denseCols = resize(cb.denseCols, len(p.valuePaths))
				if denseReady && cb.denseCols[c].valid {
					if skipScalar {
						skippedAny = true
						continue
					}
				} else {
					cb.denseCols[c].valid = false
					d, ok, _ := classifyDenseIntColumn(cb.denseCols[c], raws, nil)
					cb.denseCols[c] = d
					if ok && skipScalar {
						ctx.values[c] = ctx.values[c][:0]
						skippedAny = true
						continue
					}
				}
			} else {
				ctx.invalidateDenseCol(c)
			}
			col := resize(ctx.values[c], len(raws))
			for j, r := range raws {
				col[j] = classifyRawInto(r, text)
			}
			ctx.values[c] = col
		}
	} else {
		for _, c := range cols {
			raws := w.raws[c]
			if populateDense, skipScalar := p.columnBatchValueColMode(c); populateDense {
				cb := ctx.ensureCB()
				cb.denseCols = resize(cb.denseCols, len(p.valuePaths))
				if denseReady && cb.denseCols[c].valid {
					if skipScalar {
						skippedAny = true
						continue
					}
				} else {
					cb.denseCols[c].valid = false
					d, ok, err := classifyDenseIntColumn(cb.denseCols[c], raws, w.cancel)
					cb.denseCols[c] = d
					if err != nil {
						return err
					}
					if ok && skipScalar {
						ctx.values[c] = ctx.values[c][:0]
						skippedAny = true
						continue
					}
				}
			} else {
				ctx.invalidateDenseCol(c)
			}
			col := resize(ctx.values[c], len(raws))
			for j, r := range raws {
				if err := cancellationCheckpoint(w.cancel, j); err != nil {
					return err
				}
				col[j] = classifyRawInto(r, text)
			}
			ctx.values[c] = col
		}
		if err := w.checkCanceled(); err != nil {
			return err
		}
	}
	if skippedAny && p.where != nil && p.where.isColumnBatchShape() && !p.where.canColumnBatchFilter(ctx.denseColsSlice(), 0) {
		denseCols := ctx.denseColsSlice()
		for _, c := range cols {
			if c < len(denseCols) && denseCols[c].valid && len(ctx.values[c]) == 0 && p.where.referencesCol(c) {
				ctx.values[c] = denseCols[c].materializeScalars(ctx.values[c])
			}
		}
	}
	return nil
}

func (ctx *execCtx) extractNums(p *plan, rows []int, gather bool, w *Workspace) error {
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	for i, cp := range p.numPaths {
		if err := cancellationCheckpoint(w.cancel, i); err != nil {
			return err
		}
		nc, err := ctx.numericColumn(ctx.nums[i], cp, rows, gather, w)
		if err != nil {
			return err
		}
		ctx.nums[i] = nc
	}
	return nil
}

func (ctx *execCtx) extractSnapshotNums(p *plan, snapshot store.Snapshot, rows []store.Location, gather bool, w *Workspace) error {
	return ctx.extractSnapshotNumCols(p, snapshot, p.lateNums, rows, gather, w)
}

// extractSnapshotNumCols is extractSnapshotNums restricted to a column list, so
// a fan-out clause can fill its own numeric columns from its own table
// through the same routine the driving side uses.
func (ctx *execCtx) extractSnapshotNumCols(p *plan, snapshot store.Snapshot, cols []int, rows []store.Location, gather bool, w *Workspace) error {
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	for at, i := range cols {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return err
		}
		cp := p.numPaths[i]
		var raws []vibejson.RawValue
		var err error
		switch {
		case cp.single && gather:
			// The field primitive rather than the pointer walk, for the reason
			// on AppendFieldRows — a
			// document whose root is an array makes a named pointer token an
			// error and a named member merely absent, and which of those a
			// query sees must not depend on how many rows the planner decided
			// to read.
			raws = snapshot.AppendFieldRows(w.numRaws[:0], rows, cp.name, &ctx.cache)
		case cp.single:
			raws = snapshot.AppendField(w.numRaws[:0], cp.name, &ctx.cache)
		case gather:
			raws, err = snapshot.AppendPointerRows(w.numRaws[:0], rows, cp.pointerForStore())
		default:
			raws, err = snapshot.AppendPointer(w.numRaws[:0], cp.pointerForStore())
		}
		if err != nil {
			return err
		}
		if err := w.checkCanceled(); err != nil {
			return err
		}
		w.numRaws = raws
		ctx.nums[i], err = numericRawsCancelable(ctx.nums[i], raws, w.cancel)
		if err != nil {
			return err
		}
	}
	return nil
}

// rawColumn reads one value column, either as a fused sequential pass over
// every row or as a sparse gather of exactly rows. The choice is an explicit
// flag rather than a nil check on rows, because an empty gather is a real
// answer: a filter that selected nothing must read nothing, not fall back to
// scanning the whole column.
func (ctx *execCtx) rawColumn(dst []vibejson.RawValue, cp compiledPath, rows []int, gather bool) ([]vibejson.RawValue, error) {
	if gather {
		if cp.single {
			return ctx.cache.AppendFieldRows(dst, ctx.s, rows, cp.name), nil
		}
		return ctx.s.AppendPointerRows(dst, rows, cp.pointer)
	}
	if cp.single {
		return ctx.cache.AppendField(dst, ctx.s, cp.name), nil
	}
	return ctx.s.AppendPointer(dst, cp.pointer)
}

func (ctx *execCtx) numericColumn(dst numColumn, cp compiledPath, rows []int, gather bool, w *Workspace) (numColumn, error) {
	raws, err := ctx.rawColumn(w.numRaws[:0], cp, rows, gather)
	if err != nil {
		return numColumn{}, err
	}
	if err := w.checkCanceled(); err != nil {
		return numColumn{}, err
	}
	w.numRaws = raws
	return numericRawsCancelable(dst, raws, w.cancel)
}

func numericRawsCancelable(dst numColumn, raws []vibejson.RawValue, cancel *CancelFlag) (numColumn, error) {
	return numericRawsDenseCancelable(dst, raws, cancel)
}

func (p *plan) selectRows(ctx *execCtx, candidates []int, compact bool, w *Workspace) ([]int, error) {
	if err := p.validateSQLJoinOuterDomains(
		ctx.values, w.eval.binds, 0, ctx.rows, w.cancel,
	); err != nil {
		return nil, err
	}
	if err := p.validateSQLPathDomains(
		ctx.values, w.eval.correlations, 0, ctx.rows, w.cancel,
	); err != nil {
		return nil, err
	}
	selected := w.selected[:0]
	cancel := w.cancel
	if cancel != nil {
		switch {
		case p.where == nil:
			selected = resize(selected[:0], ctx.rows)
			for row := 0; row < ctx.rows; row++ {
				if err := cancellationCheckpoint(cancel, row); err != nil {
					w.selected = selected[:row]
					return nil, err
				}
				selected[row] = row
			}
		case compact || candidates == nil:
			if p.where.canColumnBatchFilter(ctx.denseColsSlice(), 0) {
				const spanRows = cancellationCheckMask + 1
				for lo := 0; lo < ctx.rows; lo += spanRows {
					if err := cancellationError(cancel); err != nil {
						w.selected = selected
						return nil, w.eval.errorOr(err)
					}
					end := min(lo+spanRows, ctx.rows)
					selected, _ = p.where.selectSpanColumnBatch(selected, ctx, lo, end)
				}
				break
			}
			var err error
			selected, err = selectSpanCancelable(
				p.where, selected, ctx.values, 0, ctx.rows, &w.eval, cancel,
			)
			if err != nil {
				w.selected = selected
				return nil, err
			}
		default:
			if denseCols := ctx.denseColsSlice(); p.where.canColumnBatchFilter(denseCols, 0) {
				for i, row := range candidates {
					if err := cancellationCheckpoint(cancel, i); err != nil {
						w.selected = selected
						return nil, w.eval.errorOr(err)
					}
					if p.where.evalDense(denseCols, row) {
						selected = append(selected, row)
					}
				}
				break
			}
			for i, row := range candidates {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					w.selected = selected
					return nil, w.eval.errorOr(err)
				}
				if p.where.eval(ctx.values, row, &w.eval) {
					selected = append(selected, row)
				}
			}
		}
		w.selected = selected
		if err := cancellationError(cancel); err != nil {
			return nil, w.eval.errorOr(err)
		}
		return selected, nil
	}
	switch {
	case p.where == nil:
		selected = resize(selected[:0], ctx.rows)
		for row := range selected {
			selected[row] = row
		}
	case compact || candidates == nil:
		// A dense scan is where the per-row dispatch is worth hoisting, and it
		// is the only shape that can be: a candidate list is already a sparse
		// walk whose cost is the indirection, not the switch.
		if out, ok := p.where.selectSpanColumnBatch(selected, ctx, 0, ctx.rows); ok {
			selected = out
			break
		}
		if out, ok := p.where.selectSpan(selected, ctx.values, 0, ctx.rows); ok {
			selected = out
			break
		}
		for row := 0; row < ctx.rows; row++ {
			if p.where.eval(ctx.values, row, &w.eval) {
				selected = append(selected, row)
			}
		}
	default:
		if denseCols := ctx.denseColsSlice(); p.where.canColumnBatchFilter(denseCols, 0) {
			for _, row := range candidates {
				if p.where.evalDense(denseCols, row) {
					selected = append(selected, row)
				}
			}
			break
		}
		for _, row := range candidates {
			if p.where.eval(ctx.values, row, &w.eval) {
				selected = append(selected, row)
			}
		}
	}
	w.selected = selected
	return selected, nil
}

// selectSpanCancelable keeps the dense predicate evaluator's hoisted dispatch
// while inserting a checkpoint between fixed-size spans. Falling back to eval
// is still span-bounded for predicate shapes selectSpan deliberately declines.
// The nil cancellation path never calls this helper, so its single whole-span
// dispatch remains exactly as before.
func selectSpanCancelable(
	p *compiledPredicate,
	dst []int,
	cols [][]scalar,
	lo, hi int,
	eval *evalScratch,
	cancel *CancelFlag,
) ([]int, error) {
	const spanRows = cancellationCheckMask + 1
	for lo < hi {
		if err := cancellationError(cancel); err != nil {
			return dst, eval.errorOr(err)
		}
		end := min(lo+spanRows, hi)
		if out, ok := p.selectSpan(dst, cols, lo, end); ok {
			dst = out
		} else {
			for row := lo; row < end; row++ {
				if p.eval(cols, row, eval) {
					dst = append(dst, row)
				}
			}
		}
		lo = end
	}
	if err := cancellationError(cancel); err != nil {
		return dst, eval.errorOr(err)
	}
	return dst, nil
}

func (p *plan) candidateRows(s *store.Segment, w *Workspace) []int {
	if p.where == nil || !s.Postings || p.requiresSQLDomainScan() {
		return nil
	}
	rows, ok := p.where.candidates(s, w)
	if !ok {
		return nil
	}
	if rows == nil {
		return []int{} // A non-nil empty set distinguishes an index miss from a full scan.
	}
	return rows
}

// --- fan-out expansion ------------------------------------------------------

// Fan-out turns a selection of driving rows into a selection of (driving,
// joined) pairs, and then makes every column in the plan indexed by pair rather
// than by driving row. That second half is the point: once the columns are
// expanded, projection, ordering, grouping, aggregation, and result
// materialization index them by row exactly as they always have, and none of
// them has to know that two of the columns came from a different table.
//
// The order is defined and structural: driving ordinal ascending, and within
// one driving row, joined-row address ascending. The first half is the
// selection the filter phase produced, which is ascending by construction —
// including across parallel workers, whose ranges are concatenated in range
// order. The second is the chain order joinBuild.index deliberately builds.
// Nothing here sorts to obtain either.

// expandPairs walks the selection and produces one pair per matching joined
// row, filling the pair's driving scan ordinal, driving address, and joined
// address.
//
// limit stops the walk once the result cannot grow: for a plan whose output
// order is the pair order, the pairs past the limit cannot reach the result, so
// producing them is work with no consumer. An ordered, grouped, or aggregated
// plan passes no limit, because it has to see every pair before it knows which
// ones survive.
func (ctx *execCtx) expandPairs(p *plan, j *planJoin, b *joinBinding, selected []int, addresses []store.Location, limit int, w *Workspace) error {
	outerScan, outerRows := w.pairOuterScan[:0], w.pairOuterRows[:0]
	inner, innerPair := w.pairInner[:0], w.pairInnerPair[:0]
	joinCol := j.outerPath
	mapInner := j.left && (len(j.innerCols) != 0 || len(j.innerNums) != 0)
	maxPairs := w.joinPairBudget.maxPairs()
	if limit > 0 && (maxPairs < 0 || limit < maxPairs) {
		maxPairs = limit
	}
	for i, row := range selected {
		if err := cancellationCheckpoint(w.cancel, i); err != nil {
			w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
			w.pairInner, w.pairInnerPair = inner, innerPair
			return err
		}
		remaining := -1
		if maxPairs >= 0 {
			remaining = maxPairs - len(outerScan)
			if remaining <= 0 {
				if limit > 0 && len(outerScan) >= limit {
					break
				}
				w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
				w.pairInner, w.pairInnerPair = inner, innerPair
				w.joinPairBudget.commitPairs(len(outerScan))
				return w.joinPairBudget.pairError(len(outerScan) + 1)
			}
		}
		var (
			found    int
			overflow bool
		)
		innerLimit := -1
		if remaining >= 0 {
			innerLimit = len(inner) + remaining
		}
		cell := ctx.values[joinCol][row]
		if strictSQLJoinOrigin(j.origin) {
			if err := b.sqlComparisonError(
				cell, j.slot, bareJoinOrigin(j.origin),
			); err != nil {
				w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
				w.pairInner, w.pairInnerPair = inner, innerPair
				return err
			}
		}
		inner, found, overflow = b.build.appendMatches(
			inner, cell, innerLimit,
		)
		pairAt := len(outerScan)
		if mapInner {
			for range found {
				outerScan = append(outerScan, row)
				outerRows = append(outerRows, addresses[i])
				innerPair = append(innerPair, pairAt)
				pairAt++
			}
		} else {
			for range found {
				outerScan = append(outerScan, row)
				outerRows = append(outerRows, addresses[i])
			}
		}
		if found == 0 && j.left {
			outerScan = append(outerScan, row)
			outerRows = append(outerRows, addresses[i])
		}
		if overflow {
			if limit > 0 && len(outerScan) >= limit {
				outerScan, outerRows = outerScan[:limit], outerRows[:limit]
				break
			}
			w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
			w.pairInner, w.pairInnerPair = inner, innerPair
			w.joinPairBudget.commitPairs(len(outerScan))
			return w.joinPairBudget.pairError(len(outerScan) + 1)
		}
		if limit > 0 && len(outerScan) >= limit {
			outerScan, outerRows = outerScan[:limit], outerRows[:limit]
			break
		}
	}
	w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
	w.pairInner, w.pairInnerPair = inner, innerPair
	w.joinPairBudget.commitPairs(len(outerScan))
	return w.joinPairBudget.chargeNode()
}

// pairLimit is the number of pairs the expansion may stop at, or zero when it
// must produce all of them. It is truncateEarly's rule restated over pairs: a
// LIMIT decides the result only when nothing downstream can reorder or reduce
// what reaches it.
func (p *plan) pairLimit() int {
	if p.grouped || p.singleRow || len(p.order) != 0 || !p.hasLimit {
		return 0
	}
	return p.limit
}

// locateSelected resolves the selection's scan ordinals to stable addresses in
// the driving table, which is what a gather at pair granularity needs.
func (ctx *execCtx) locateSelected(
	snapshot store.Snapshot,
	selected []int,
	compact bool,
	w *Workspace,
) ([]store.Location, error) {
	rows := w.lateStoreRows[:0]
	if compact {
		if w.cancel == nil {
			for _, row := range selected {
				rows = append(rows, w.storeRows[row])
			}
		} else {
			for i, row := range selected {
				if err := cancellationCheckpoint(w.cancel, i); err != nil {
					return rows, err
				}
				rows = append(rows, w.storeRows[row])
			}
		}
	} else {
		// An uncompacted scan numbered its rows by position in the snapshot's
		// live chunk/slot order, which is the order the live masks enumerate.
		w.liveMasks = snapshot.AppendLiveMasks(w.liveMasks[:0])
		if err := w.checkCanceled(); err != nil {
			return rows, err
		}
		var err error
		rows, err = appendMaskLocations(rows, w.liveMasks, selected, w.cancel)
		if err != nil {
			return rows, err
		}
	}
	w.lateStoreRows = rows
	return rows, cancellationError(w.cancel)
}

// materializeFanOut is materializeSnapshot for a plan whose join produces pairs.
//
// Every column ends up indexed by pair. The driving table's output columns
// and its numeric columns are gathered directly at the pairs' driving
// addresses, which repeat — a gather already accepts repeats, so fan-out needs
// nothing new from the storage layer. The joined table's columns are
// gathered at the pairs' joined addresses through the same routine, against its
// own snapshot. The driving table's filter columns already exist at scan
// granularity and are spread onto the pair positions instead of re-read.
func (ctx *execCtx) materializeFanOut(p *plan, snapshot store.Snapshot, catalog heapCatalog, selected []int, compact bool, w *Workspace) ([]int, error) {
	j := &p.joins[p.fanOutJoin]
	b := &w.joins[j.slot]
	w.joinPairBudget.begin(p, j)
	if p.hasLimit && p.limit == 0 {
		w.pairOuterScan = w.pairOuterScan[:0]
		w.pairOuterRows = w.pairOuterRows[:0]
		w.pairInner = w.pairInner[:0]
		w.pairInnerPair = w.pairInnerPair[:0]
		ctx.rows = 0
		w.selected = w.selected[:0]
		return w.selected, nil
	}
	addresses, err := ctx.locateSelected(snapshot, selected, compact, w)
	if err != nil {
		return nil, err
	}
	if err := ctx.expandPairs(p, j, b, selected, addresses, p.pairLimit(), w); err != nil {
		return nil, err
	}

	if err := ctx.extractSnapshotValues(
		p, snapshot, p.lateCols, w.pairOuterRows, true, &w.lateText, w,
	); err != nil {
		return nil, err
	}
	if err := ctx.extractSnapshotNumCols(
		p, snapshot, p.lateNums, w.pairOuterRows, true, w,
	); err != nil {
		return nil, err
	}
	joined, ok := catalog.Table(j.collection)
	if !ok {
		return nil, fmt.Errorf(
			"query: join: table %q is not in the database snapshot", j.collection)
	}
	if err := ctx.extractSnapshotValues(
		p, joined, j.innerCols, w.pairInner, true, &w.lateText, w,
	); err != nil {
		return nil, err
	}
	if err := ctx.extractSnapshotNumCols(
		p, joined, j.innerNums, w.pairInner, true, w,
	); err != nil {
		return nil, err
	}
	if j.left {
		ctx.nullExtendJoined(p, j, w)
	}
	return ctx.spreadOnto(p, w.pairOuterScan, w), nil
}

// nullExtendJoined scatters the matched joined columns onto the full LEFT JOIN
// pair space. Positions without a build-side row remain the zero scalar, which
// is the executor's NULL representation.
func (ctx *execCtx) nullExtendJoined(p *plan, j *planJoin, w *Workspace) {
	pairs := len(w.pairOuterScan)
	w.pairValues = resize(w.pairValues, len(ctx.values))
	for _, col := range j.innerCols {
		src := ctx.values[col]
		dst := resize(w.pairValues[col], pairs)
		clear(dst)
		for match, pair := range w.pairInnerPair {
			dst[pair] = src[match]
		}
		ctx.values[col], w.pairValues[col] = dst, src
	}
	w.pairNums = resize(w.pairNums, len(ctx.nums))
	for _, col := range j.innerNums {
		ctx.nums[col].materializeScalars()
		src := ctx.nums[col].vals
		dst := resize(w.pairNums[col], pairs)
		clear(dst)
		for match, pair := range w.pairInnerPair {
			dst[pair] = src[match]
		}
		ctx.nums[col].vals, w.pairNums[col] = dst, src
	}
}

// spreadOnto rewrites the driving table's filter columns so that they are
// indexed by pair, and renumbers the selection to the identity — the same
// contract compactOnto has, for a permutation that repeats rather than one that
// only ever moves a row down.
//
// It cannot work in place for that reason: a pair list is longer than the
// selection it came from, so writing pair i would overwrite a driving row some
// later pair still has to read. Each column is therefore spread into a second
// buffer and the two are swapped, which keeps both at their high-water marks
// and leaves the next execution's extraction refilling storage it already owns.
func (ctx *execCtx) spreadOnto(p *plan, pairs []int, w *Workspace) []int {
	w.pairValues = resize(w.pairValues, len(ctx.values))
	for _, c := range p.filterCols {
		src := ctx.values[c]
		dst := resize(w.pairValues[c], len(pairs))
		for i, row := range pairs {
			dst[i] = src[row]
		}
		ctx.values[c], w.pairValues[c] = dst, src
	}
	ctx.rows = len(pairs)
	selected := resize(w.selected[:0], len(pairs))
	for i := range selected {
		selected[i] = i
	}
	w.selected = selected
	return selected
}
