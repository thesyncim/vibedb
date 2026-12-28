package query

import (
	"bytes"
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
				if err := w.cancel.checkpoint(i); err != nil {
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
	rows, err := ctx.locateSelected(snapshot, selected, compact, w)
	if err != nil {
		return nil, err
	}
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
				if err := cancel.checkpoint(i); err != nil {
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
		if err := cancel.checkpoint(i); err != nil {
			return selected, err
		}
		selected[i] = i
	}
	return selected, cancel.err()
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
		if err := cancel.checkpoint(i); err != nil {
			return dst, err
		}
		count := bits.OnesCount64(mask.Bits)
		word, ordinal := mask.Bits, base
		for next < len(rows) && rows[next] < base+count {
			if err := cancel.checkpoint(next); err != nil {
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
	return dst, cancel.err()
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
		if err := w.cancel.checkpoint(at); err != nil {
			return err
		}
		raws, err := ctx.rawColumn(w.raws[c][:0], p.valuePaths[c], rows, gather)
		if err != nil {
			return err
		}
		if err := w.cancel.err(); err != nil {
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
		if err := w.cancel.checkpoint(at); err != nil {
			return err
		}
		raws, err := ctx.rawSnapshotColumn(w.raws[c][:0], snapshot, p.valuePaths[c], rows, gather)
		if err != nil {
			return err
		}
		if err := w.cancel.err(); err != nil {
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
		if err := cancel.checkpoint(i); err != nil {
			return 0, err
		}
		b := r.Bytes()
		if r.Kind() == document.String && bytes.IndexByte(b, '\\') >= 0 {
			need += len(b)
		}
	}
	if err := cancel.err(); err != nil {
		return 0, err
	}
	return need, nil
}

func (ctx *execCtx) classifyDenseCol(p *plan, c int, raws []vibejson.RawValue, denseReady bool, cancel *CancelFlag) (skip bool, err error) {
	_, skipScalar := p.columnBatchValueColMode(c)
	cb := ctx.ensureCB()
	cb.denseCols = resize(cb.denseCols, len(p.valuePaths))
	if denseReady && cb.denseCols[c].valid {
		return skipScalar, nil
	}
	cb.denseCols[c].valid = false
	d, ok, err := classifyDenseIntColumn(cb.denseCols[c], raws, cancel)
	cb.denseCols[c] = d
	if err != nil {
		return false, err
	}
	if ok && skipScalar {
		ctx.values[c] = ctx.values[c][:0]
		return true, nil
	}
	return false, nil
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
			if populateDense, _ := p.columnBatchValueColMode(c); populateDense {
				if skip, _ := ctx.classifyDenseCol(p, c, raws, denseReady, nil); skip {
					skippedAny = true
					continue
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
			if populateDense, _ := p.columnBatchValueColMode(c); populateDense {
				skip, err := ctx.classifyDenseCol(p, c, raws, denseReady, w.cancel)
				if err != nil {
					return err
				}
				if skip {
					skippedAny = true
					continue
				}
			} else {
				ctx.invalidateDenseCol(c)
			}
			col := resize(ctx.values[c], len(raws))
			for j, r := range raws {
				if err := w.cancel.checkpoint(j); err != nil {
					return err
				}
				col[j] = classifyRawInto(r, text)
			}
			ctx.values[c] = col
		}
		if err := w.cancel.err(); err != nil {
			return err
		}
	}
	if skippedAny {
		ctx.restoreFilterScalars(p.where, cols)
	}
	return nil
}

func (ctx *execCtx) extractNums(p *plan, rows []int, gather bool, w *Workspace) error {
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	for i, cp := range p.numPaths {
		if err := w.cancel.checkpoint(i); err != nil {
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
		if err := w.cancel.checkpoint(at); err != nil {
			return err
		}
		raws, err := ctx.rawSnapshotColumn(w.numRaws[:0], snapshot, p.numPaths[i], rows, gather)
		if err != nil {
			return err
		}
		if err := w.cancel.err(); err != nil {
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

// rawSnapshotColumn is rawColumn over a heap snapshot. A single top-level
// field goes through the fused shape-routed column primitive in both the dense
// and gathered phases: the pointer walk and the field primitive disagree on a
// document whose root is an array, where a named pointer token is a pointer
// error and an absent member is simply absent. Routing every single-field
// extraction through one primitive keeps results independent of how much of
// the table the planner chose to read.
func (ctx *execCtx) rawSnapshotColumn(dst []vibejson.RawValue, snapshot store.Snapshot, cp compiledPath, rows []store.Location, gather bool) ([]vibejson.RawValue, error) {
	if gather {
		if cp.single {
			return snapshot.AppendFieldRows(dst, rows, cp.name, &ctx.cache), nil
		}
		return snapshot.AppendPointerRows(dst, rows, cp.pointerForStore())
	}
	if cp.single {
		return snapshot.AppendField(dst, cp.name, &ctx.cache), nil
	}
	return snapshot.AppendPointer(dst, cp.pointerForStore())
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
	if err := w.cancel.err(); err != nil {
		return numColumn{}, err
	}
	w.numRaws = raws
	return numericRawsCancelable(dst, raws, w.cancel)
}
