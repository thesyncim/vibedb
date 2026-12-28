package query

import (
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (p *plan) tryRunFileTinJoinedTopK(
	e *Exec,
	t *fileTinScratch,
	in *fileTinJoinInner,
	j *planJoin,
	snapshot *durable.Snapshot,
	maxBatchBytes int64,
	stats ExecStats,
) (bool, error) {
	spec := p.tinTopK
	w := &e.Workspace
	if spec.slot < 0 || spec.slot >= len(w.matchQueries) ||
		spec.slot >= len(w.matchTinBuilds) || w.matchTinBuilds[spec.slot] == nil {
		return false, nil
	}
	build := w.matchTinBuilds[spec.slot]
	router := w.matchTinRouter
	if !build.Ready() || router == nil {
		return false, nil
	}
	need := spec.offset + spec.limit
	if need <= 0 || need < spec.offset {
		return false, nil
	}

	q := w.matchQueries[spec.slot]
	snapRows := snapshot.Len()
	if snapRows < 4 {
		// AppendCandidateMasks requires len(ids)*4 <= rows; small tables take
		// the instant RangeRawBuffer path instead.
		return false, nil
	}

	// For a LEFT JOIN with no outer residual WHERE predicate, every outer hit
	// emits at least one joined row, so batchK = need suffices in a single pass.
	// For INNER JOIN or residual outer WHERE, use progressive Top-K batching.
	var batchK int
	if j.left && !spec.hasResidual {
		batchK = need
	} else {
		batchK = max(need*4, 64)
	}
	maxProbe := int(min(snapRows, uint64(math.MaxInt32)))
	if batchK > maxProbe {
		batchK = maxProbe
	}

	evaluated := 0
	var payload int64
	var totalScanned uint64
	var batches uint64

	for {
		if err := w.cancel.err(); err != nil {
			return true, err
		}
		hits, err := build.Score(q, batchK, w.tinScratch(build), w.matchScored[:0])
		if err != nil {
			return true, err
		}
		w.matchScored = hits
		exhausted := len(hits) < batchK

		if len(hits) > evaluated {
			newHits := hits[evaluated:]
			ok, err := t.fetchHitsBatch(e, snapshot, build, router, newHits, true, maxBatchBytes)
			if err != nil {
				return true, err
			}
			if !ok {
				return false, nil
			}
			if err := p.emitFileTinJoinedBatch(
				&e.Result, t, in, j, spec.slot, spec.skipScoreValue, spec.skipScoreCol,
				spec.hasResidual, need, &payload,
			); err != nil {
				return true, err
			}
			totalScanned += uint64(len(t.fetched))
			batches++
			evaluated = len(hits)
		}

		if e.Result.RowCount >= need || exhausted {
			e.Result.tinScoresActive = true
			e.Result.tinSkipOffset = 0
			w.tinTopKPlan = p
			stats.Workers = 1
			stats.IndexBounded = true
			stats.CandidateRows = totalScanned
			stats.RowsScanned = totalScanned
			stats.Batches = batches
			e.Stats = stats
			return true, nil
		}
		if batchK >= maxProbe {
			// Scored every indexed document without hitting need: we're done.
			e.Result.tinScoresActive = true
			e.Result.tinSkipOffset = 0
			w.tinTopKPlan = p
			stats.Workers = 1
			stats.IndexBounded = true
			stats.CandidateRows = totalScanned
			stats.RowsScanned = totalScanned
			stats.Batches = batches
			e.Stats = stats
			return true, nil
		}
		nextK := batchK * 4
		if nextK <= batchK || nextK > maxProbe {
			nextK = maxProbe
		}
		batchK = nextK
	}
}

func (p *plan) runFileTinJoinedFull(
	e *Exec,
	t *fileTinScratch,
	in *fileTinJoinInner,
	j *planJoin,
	snapshot *durable.Snapshot,
	maxBatchBytes int64,
	stats ExecStats,
) error {
	w := &e.Workspace
	matchSlot, matchCol := p.where.findDrivingMatchSlot()
	var build *durable.TinBuild
	var q tin.Query
	haveBuild := false
	if matchSlot >= 0 && matchSlot < len(w.matchTinBuilds) && w.matchTinBuilds[matchSlot] != nil &&
		w.matchTinBuilds[matchSlot].Ready() {
		build = w.matchTinBuilds[matchSlot]
		q = w.matchQueries[matchSlot]
		haveBuild = true
	}

	// Determine an output pair limit when there is no plan-level ORDER BY
	// and p itself enforces LIMIT (non-scalar statements without SCORE()).
	pairCap := math.MaxInt
	if len(p.order) == 0 && p.hasLimit {
		pairCap = p.limit
	}

	var payload int64
	var totalScanned uint64
	var batches uint64

	// Try direct TinBuild.Score(q, 0) + masked fetch first when snapshot has
	// >= 4 rows and the match set fits in memory: avoids scanning non-matching
	// outer documents altogether.
	usedPruned := false
	if haveBuild && w.matchTinRouter != nil && snapshot.Len() >= 4 &&
		p.matchCount == 1 && !p.requiresSQLDomainScan() {
		foundMatch, hasResidual := p.where.classifyTinWhere(p.where.findMatchNode(matchSlot), true)
		if foundMatch {
			hits, err := build.Score(q, 0, w.tinScratch(build), w.matchScored[:0])
			if err != nil {
				return err
			}
			w.matchScored = hits
			if len(hits) == 0 {
				e.Result.tinScoresActive = true
				stats.Workers = 1
				stats.IndexBounded = true
				e.Stats = stats
				return nil
			}
			if ok, err := t.fetchHitsBatch(e, snapshot, build, w.matchTinRouter, hits, false, maxBatchBytes); err != nil {
				return err
			} else if ok {
				// Restore lexical RangeRaw arrival order so ties and unordered
				// results match a full scan deterministically.
				slices.SortFunc(t.fetched, func(a, b fileTinRow) int {
					return cmp.Compare(a.arrival, b.arrival)
				})
				if err := p.emitFileTinJoinedBatch(
					&e.Result, t, in, j, matchSlot, -1, -1,
					hasResidual, pairCap, &payload,
				); err != nil {
					return err
				}
				totalScanned = uint64(len(t.fetched))
				batches = 1
				usedPruned = true
			}
		}
	}

	if !usedPruned {
		// Exact RangeRawBuffer scan over snapshot (handles < 4 row tables,
		// non-conjunctive ==>, multi-==>, or large match sets).
		computeScore := haveBuild && matchCol >= 0
		if computeScore {
			if _, err := build.RefreshScoreStats(q, &in.scoreStats, w.tinScratch(build)); err != nil {
				return err
			}
		}

		const outerBatchRows = 256
		in.outerData = in.outerData[:0]
		in.outerEnds = in.outerEnds[:0]
		stopLimit := false

		drainOuter := func() error {
			rows := len(in.outerEnds)
			if rows == 0 {
				return nil
			}
			ctx, err := p.extractOuterJoinBatch(j, &t.work, &in.outerDocs, in.outerData, in.outerEnds, -1)
			if err != nil {
				return err
			}
			for row := 0; row < rows; row++ {
				if e.Result.RowCount >= pairCap {
					stopLimit = true
					break
				}
				if err := w.cancel.checkpoint(row); err != nil {
					return err
				}
				if p.where != nil {
					if !t.work.eval.evalResidualPred(p.where, -1, j.slot, ctx.values, row) {
						if err := t.work.eval.firstError(); err != nil {
							return err
						}
						continue
					}
					if err := t.work.eval.firstError(); err != nil {
						return err
					}
				}
				var score float64
				if computeScore {
					c := ctx.values[matchCol][row]
					if c.kind == kindString {
						score = tin.ScoreSingleBytes(byteview.Bytes(c.sval), q, &in.scoreStats, &in.scoreScratch)
					}
				}
				if err := p.joinAndEmitOneOuterRow(
					&e.Result, t, in, j, ctx, row, score, -1, pairCap, &payload,
				); err != nil {
					return err
				}
			}
			totalScanned += uint64(rows)
			batches++
			in.outerData = in.outerData[:0]
			in.outerEnds = in.outerEnds[:0]
			return nil
		}

		var scanErr error
		outerVRT := snapshot.TypedTupleSchema()
		in.outerOverflow, scanErr = snapshot.RangeRawBuffer(in.outerOverflow[:0], func(_, value []byte) error {
			if stopLimit {
				return errFileExecutionStopped
			}
			if err := w.cancel.err(); err != nil {
				return err
			}
			var err error
			if in.outerData, err = durable.AppendRowDocument(in.outerData, outerVRT, value); err != nil {
				return err
			}
			in.outerEnds = append(in.outerEnds, len(in.outerData))
			if len(in.outerEnds) >= outerBatchRows {
				if err := drainOuter(); err != nil {
					return err
				}
				if stopLimit {
					return errFileExecutionStopped
				}
			}
			return nil
		})
		if scanErr != nil && scanErr != errFileExecutionStopped {
			return scanErr
		}
		if !stopLimit {
			if err := drainOuter(); err != nil {
				return err
			}
		}
	}

	// Apply plan-level ORDER BY + LIMIT if present (non-scalar queries).
	if len(p.order) > 0 && e.Result.RowCount > 0 {
		if err := e.Result.sortFileTinJoined(p, in, w.cancel); err != nil {
			return err
		}
	}
	if p.hasLimit && e.Result.RowCount > p.limit {
		e.Result.truncateRows(p.limit)
	}

	e.Result.tinScoresActive = haveBuild
	stats.Workers = 1
	stats.IndexBounded = usedPruned
	stats.CandidateRows = totalScanned
	stats.RowsScanned = totalScanned
	stats.Batches = batches
	e.Stats = stats
	return nil
}

func (pd *compiledPredicate) findMatchNode(slot int) *compiledPredicate {
	if pd == nil {
		return nil
	}
	if pd.kind == predMatch && pd.slot == slot {
		return pd
	}
	for _, kid := range pd.kids {
		if found := kid.findMatchNode(slot); found != nil {
			return found
		}
	}
	return nil
}

func (p *plan) emitFileTinJoinedBatch(
	result *Result,
	t *fileTinScratch,
	in *fileTinJoinInner,
	j *planJoin,
	matchSlot, skipVal, skipCol int,
	evalResidual bool,
	pairCap int,
	payload *int64,
) error {
	if len(t.fetched) == 0 || result.RowCount >= pairCap {
		return nil
	}
	ctx, err := p.extractOuterJoinBatch(j, &t.work, &t.docs, t.data, t.ends, skipVal)
	if err != nil {
		return err
	}
	for at, fr := range t.fetched {
		if result.RowCount >= pairCap {
			break
		}
		if err := t.work.cancel.checkpoint(at); err != nil {
			return err
		}
		if evalResidual {
			if !t.work.eval.evalResidualPred(p.where, matchSlot, j.slot, ctx.values, fr.idx) {
				if err := t.work.eval.firstError(); err != nil {
					return err
				}
				continue
			}
			if err := t.work.eval.firstError(); err != nil {
				return err
			}
		}
		if err := p.joinAndEmitOneOuterRow(
			result, t, in, j, ctx, fr.idx, fr.score, skipCol, pairCap, payload,
		); err != nil {
			return err
		}
	}
	return nil
}

func (p *plan) joinAndEmitOneOuterRow(
	result *Result,
	t *fileTinScratch,
	in *fileTinJoinInner,
	j *planJoin,
	outerCtx *execCtx,
	outerRow int,
	score float64,
	skipCol int,
	pairCap int,
	payload *int64,
) error {
	outerKey := outerCtx.values[j.outerPath][outerRow]
	if err := in.checkSQLOuterDomain(outerKey, j); err != nil {
		return err
	}
	var matched int
	in.matches, matched, _ = in.build.appendMatches(in.matches[:0], outerKey, -1)
	if matched == 0 {
		if !j.left {
			return nil
		}
		return p.emitOneJoinedPair(result, t, in, outerCtx, outerRow, -1, score, skipCol, payload)
	}
	for m := 0; m < matched; m++ {
		if result.RowCount >= pairCap {
			break
		}
		innerIdx := int(in.matches[m].Chunk)
		if err := p.emitOneJoinedPair(result, t, in, outerCtx, outerRow, innerIdx, score, skipCol, payload); err != nil {
			return err
		}
	}
	return nil
}

func (p *plan) emitOneJoinedPair(
	result *Result,
	t *fileTinScratch,
	in *fileTinJoinInner,
	outerCtx *execCtx,
	outerRow int,
	innerRow int, // -1 for LEFT JOIN NULL-extension
	score float64,
	skipCol int,
	payload *int64,
) error {
	rowCells := resize(t.cells[:0], len(p.columns))
	t.cells = rowCells

	rowPayload := int64(0)
	for col, column := range p.columns {
		if col == skipCol {
			rowCells[col] = Cell{}
			continue
		}
		var value scalar
		if column.value >= 0 {
			if pos := in.innerColPos[column.value]; pos >= 0 {
				if innerRow >= 0 {
					value = in.scalars[innerRow*in.numCols+pos]
				} else {
					value = scalar{kind: kindNull}
				}
			} else {
				value = outerCtx.values[column.value][outerRow]
			}
		} else {
			value = scalar{kind: kindNull}
		}
		cell := cellFromScalar(value)
		add := resultCellPayloadBytes(cell)
		if add < 0 || rowPayload > math.MaxInt64-add {
			clear(rowCells)
			return result.resultByteBudgetError(result.RowCount+1, math.MaxInt64)
		}
		rowPayload += add
		rowCells[col] = cell
	}
	nextPayload := saturatedBytes(*payload, rowPayload)
	required, err := result.checkResultBudget(len(p.columns), result.RowCount+1, nextPayload)
	if err != nil {
		clear(rowCells)
		return err
	}
	result.resultBytesUsed = required
	for col, cell := range rowCells {
		if col == skipCol {
			result.Columns[col].Cells = append(result.Columns[col].Cells, Cell{})
		} else {
			result.Columns[col].Cells = append(result.Columns[col].Cells, result.ownFileCell(cell))
		}
	}
	clear(rowCells)
	if len(p.order) > 0 {
		for k := range p.order {
			valIdx := p.order[k].value
			var v scalar
			if pos := in.innerColPos[valIdx]; pos >= 0 {
				if innerRow >= 0 {
					v = in.scalars[innerRow*in.numCols+pos]
				} else {
					v = scalar{kind: kindNull}
				}
			} else {
				v = outerCtx.values[valIdx][outerRow]
			}
			in.orderKeys = append(in.orderKeys, ownScalar(v, &in.orderArena))
		}
	}
	*payload = nextPayload
	result.RowCount++
	result.tinScores = append(result.tinScores, score)
	return nil
}

// extractOuterJoinBatch extracts all outer valuePaths (skipping inner paths
// and optional skipVal) for a batch of raw outer documents, using the
// top-level raw scanner fast path with automatic store.Segment fallback.
func (p *plan) extractOuterJoinBatch(
	j *planJoin,
	w *Workspace,
	docs *store.Segment,
	data []byte,
	ends []int,
	skipVal int,
) (*execCtx, error) {
	rows := len(ends)
	ctx := &w.ctx
	allTopLevel := len(p.valuePaths) > 0
	for col, path := range p.valuePaths {
		if path.join == j.slot || col == skipVal {
			continue
		}
		if _, ok := rawTopLevelPathName(path); !ok {
			allTopLevel = false
			break
		}
	}
	if allTopLevel {
		w.raws = resize(w.raws, len(p.valuePaths))
		for col, path := range p.valuePaths {
			if path.join == j.slot || col == skipVal {
				continue
			}
			raws := resize(w.raws[col], rows)
			clear(raws)
			w.raws[col] = raws
		}
		rawOK := true
		start := 0
		for row, end := range ends {
			if !rawTopLevelScalarsJoinSkip(data[start:end], p.valuePaths, j.slot, skipVal, w.raws, row) {
				rawOK = false
				break
			}
			start = end
		}
		if rawOK {
			ctx.s, ctx.rows = nil, rows
			ctx.values = resize(ctx.values, len(p.valuePaths))
			need := 0
			for col, path := range p.valuePaths {
				if path.join == j.slot || col == skipVal {
					continue
				}
				esc, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
				if err != nil {
					return nil, err
				}
				need += esc
			}
			if err := w.admitDecodedText(need); err != nil {
				return nil, err
			}
			w.text = w.text[:0]
			if cap(w.text) < need {
				w.text = make([]byte, 0, growCap(cap(w.text), need))
			}
			for col, path := range p.valuePaths {
				if path.join == j.slot || col == skipVal {
					continue
				}
				vals := resize(ctx.values[col], rows)
				raws := w.raws[col]
				for row := 0; row < rows; row++ {
					vals[row] = classifyRawInto(raws[row], &w.text)
				}
				ctx.values[col] = vals
			}
			return ctx, nil
		}
	}

	// Segment fallback for nested JSON pointers or escaped keys.
	docs.Reset()
	start := 0
	for _, end := range ends {
		if _, err := docs.Append(data[start:end]); err != nil {
			return nil, err
		}
		start = end
	}
	ctx.s, ctx.rows = docs, docs.Len()
	ctx.values = resize(ctx.values, len(p.valuePaths))
	w.raws = resize(w.raws, len(p.valuePaths))
	for col, path := range p.valuePaths {
		if path.join == j.slot || col == skipVal {
			continue
		}
		raws := resize(w.raws[col], rows)
		clear(raws)
		w.raws[col] = raws
		for row := 0; row < rows; row++ {
			doc := docs.Doc(row)
			node, found, err := doc.PointerCompiled(path.pointer)
			if err != nil {
				return nil, err
			}
			if found {
				raws[row] = node.Raw()
			}
		}
	}
	need := 0
	for col, path := range p.valuePaths {
		if path.join == j.slot || col == skipVal {
			continue
		}
		esc, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
		if err != nil {
			return nil, err
		}
		need += esc
	}
	if err := w.admitDecodedText(need); err != nil {
		return nil, err
	}
	w.text = w.text[:0]
	if cap(w.text) < need {
		w.text = make([]byte, 0, growCap(cap(w.text), need))
	}
	for col, path := range p.valuePaths {
		if path.join == j.slot || col == skipVal {
			continue
		}
		vals := resize(ctx.values[col], rows)
		raws := w.raws[col]
		for row := 0; row < rows; row++ {
			vals[row] = classifyRawInto(raws[row], &w.text)
		}
		ctx.values[col] = vals
	}
	return ctx, nil
}

func rawTopLevelScalarsJoinSkip(
	src []byte,
	paths []compiledPath,
	innerJoinSlot, skipCol int,
	dst [][]vibejson.RawValue,
	row int,
) bool {
	i := rawSkipSpace(src, 0)
	if i >= len(src) || src[i] != '{' {
		return false
	}
	i++
	for {
		i = rawSkipSpace(src, i)
		if i >= len(src) {
			return false
		}
		if src[i] == '}' {
			return true
		}
		if src[i] != '"' {
			return false
		}
		keyStart := i
		keyEnd, escaped, ok := rawScanString(src, i)
		if !ok || escaped {
			return false
		}
		i = rawSkipSpace(src, keyEnd)
		if i >= len(src) || src[i] != ':' {
			return false
		}
		i = rawSkipSpace(src, i+1)
		valueStart := i
		valueEnd, ok := rawSkipValue(src, i)
		if !ok {
			return false
		}
		key := src[keyStart+1 : keyEnd-1]
		value := vibejson.RawValue{Src: src[valueStart:valueEnd]}
		for col := range paths {
			if paths[col].join == innerJoinSlot || col == skipCol {
				continue
			}
			if rawEqualString(key, paths[col].name) {
				dst[col][row] = value
				break
			}
		}
		i = rawSkipSpace(src, valueEnd)
		if i >= len(src) {
			return false
		}
		switch src[i] {
		case ',':
			i++
		case '}':
			return true
		default:
			return false
		}
	}
}

func (result *Result) sortFileTinJoined(p *plan, in *fileTinJoinInner, cancel *CancelFlag) error {
	rows := result.RowCount
	nKeys := len(p.order)
	in.orderPerm = resize(in.orderPerm, rows)
	for i := 0; i < rows; i++ {
		in.orderPerm[i] = i
	}
	slices.SortStableFunc(in.orderPerm, func(a, b int) int {
		aBase, bBase := a*nKeys, b*nKeys
		for k := 0; k < nKeys; k++ {
			if c := compareOrderedScalar(in.orderKeys[aBase+k], in.orderKeys[bBase+k], p.order[k].dir); c != 0 {
				return c
			}
		}
		return 0
	})
	if err := cancel.err(); err != nil {
		return err
	}
	in.reorderScratch = resize(in.reorderScratch, rows)
	for col := range result.Columns {
		src := result.Columns[col].Cells
		for i, orig := range in.orderPerm {
			in.reorderScratch[i] = src[orig]
		}
		copy(src, in.reorderScratch[:rows])
	}
	clear(in.reorderScratch[:rows])
	if len(result.tinScores) == rows {
		in.reorderScores = resize(in.reorderScores, rows)
		for i, orig := range in.orderPerm {
			in.reorderScores[i] = result.tinScores[orig]
		}
		copy(result.tinScores, in.reorderScores[:rows])
	}
	return nil
}

func (result *Result) truncateRows(limit int) {
	if limit >= result.RowCount {
		return
	}
	for col := range result.Columns {
		cells := result.Columns[col].Cells
		clear(cells[limit:result.RowCount])
		result.Columns[col].Cells = cells[:limit]
	}
	if len(result.tinScores) > limit {
		result.tinScores = result.tinScores[:limit]
	}
	result.RowCount = limit
}
