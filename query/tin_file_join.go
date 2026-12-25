package query

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/tin"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// shouldSwapLegacyTinJoin reports whether a 2-table physical INNER JOIN has
// its ==> predicate on From[1] (and none on From[0]), so swapping From[1] to
// be the driving table puts ==> on the driving WHERE where SCORE() and
// direct durable TIN pushdown can evaluate it cleanly.
func shouldSwapLegacyTinJoin(tree *sqlast.SelectStmt) bool {
	if tree == nil || len(tree.From) != 2 || tree.Where == nil {
		return false
	}
	leftRef, rightRef := &tree.From[0], &tree.From[1]
	if leftRef.Kind != sqlast.RelationTable || rightRef.Kind != sqlast.RelationTable ||
		rightRef.Join != sqlast.JoinInner || rightRef.On == nil ||
		rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 {
		return false
	}
	if leftRef.Alias == "" || leftRef.Alias == rightRef.Alias {
		return false
	}
	key := &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 {
		return false
	}
	if isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) {
		return false
	}
	leftHas := selectExprHasMatchForSource(tree.Where, 0)
	rightHas := selectExprHasMatchForSource(tree.Where, 1)
	return !leftHas && rightHas
}

func selectExprHasMatch(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ExprMatch {
		return true
	}
	for _, kid := range e.Kids {
		if selectExprHasMatch(kid) {
			return true
		}
	}
	return false
}

func selectExprHasMatchForSource(e *sqlast.Expr, src int) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ExprMatch && e.Path != nil && e.Path.Source == src {
		return true
	}
	for _, kid := range e.Kids {
		if selectExprHasMatchForSource(kid, src) {
			return true
		}
	}
	return false
}

// selectSupportsDirectFileTinJoin reports whether a legacy 2-table physical
// join carries a driving-side ==> predicate that the durable executor's
// runFileTinJoined can execute directly over a durable.DatabaseSnapshot
// without materializing tables into a TIN-less heap copy.
func selectSupportsDirectFileTinJoin(tree *sqlast.SelectStmt, swapLegacyJoin bool) bool {
	if tree == nil || len(tree.From) != 2 || tree.Set != nil || tree.Where == nil {
		return false
	}
	if tree.From[0].Kind != sqlast.RelationTable || tree.From[1].Kind != sqlast.RelationTable {
		return false
	}
	if tree.Distinct || tree.Having != nil || len(tree.GroupBy) != 0 {
		return false
	}
	for i := range tree.Columns {
		if tree.Columns[i].Agg != sqlast.AggNone {
			return false
		}
		if tree.Columns[i].Scalar != nil && scalarExprHasAgg(tree.Columns[i].Scalar) {
			return false
		}
	}
	driving := 0
	if swapLegacyJoin {
		driving = 1
	}
	return selectExprHasMatchForSource(tree.Where, driving)
}

func scalarExprHasAgg(e *sqlast.ScalarExpr) bool {
	if e == nil {
		return false
	}
	if e.Agg != sqlast.AggNone {
		return true
	}
	if scalarExprHasAgg(e.Left) || scalarExprHasAgg(e.Right) || scalarExprHasAgg(e.Else) {
		return true
	}
	for i := range e.Whens {
		if scalarExprHasAgg(e.Whens[i].Result) {
			return true
		}
	}
	return false
}

// fileTinJoinInner holds reusable inner-side build state for durable
// TIN-driven 2-table joins.
type fileTinJoinInner struct {
	build         joinBuild
	sqlInnerKinds uint8
	scalars       []scalar
	numCols       int
	arena         byteSlabArena

	indexSession durable.IndexSession
	scanWork     Workspace
	docs         store.Segment
	paths        []compiledPath
	data         []byte
	ends         []int
	keys         []string
	keyText      []byte
	overflow     []byte

	// Per-execution mapping from p.valuePaths index -> inner scalar slot (or -1).
	innerColPos []int
	// Reusable match list from joinBuild.appendMatches.
	matches []store.Location

	// Pre-bound inner scan callback state to avoid per-execution closure allocs.
	onInnerRow    func([]byte, []byte) error
	curJoin       *planJoin
	curWork       *Workspace
	curTyped      *durable.TypedTupleSchema
	curNeedKeys   bool
	curBaseCols   int
	curObserveDom bool

	// Outer scan batch buffers for the non-Top-K / small-table fallback path.
	outerData      []byte
	outerEnds      []int
	outerOverflow  []byte
	outerDocs      store.Segment
	scoreStats     tin.ScoreStats
	scoreScratch   tin.TextScratch
	orderKeys      []scalar
	orderArena     byteSlabArena
	orderPerm      []int
	reorderScratch []Cell
	reorderScores  []float64
}

func (t *fileTinScratch) tinJoinInner() *fileTinJoinInner {
	if t.joinInner == nil {
		in := &fileTinJoinInner{}
		in.onInnerRow = in.appendInnerRow
		t.joinInner = in
	}
	return t.joinInner
}

func (in *fileTinJoinInner) reset() {
	in.build.reset()
	in.sqlInnerKinds = 0
	clear(in.scalars)
	in.scalars = in.scalars[:0]
	in.numCols = 0
	in.arena.reset()
	in.data = in.data[:0]
	in.ends = in.ends[:0]
	clear(in.keys)
	in.keys = in.keys[:0]
	in.keyText = in.keyText[:0]
	in.matches = in.matches[:0]
	in.outerData = in.outerData[:0]
	in.outerEnds = in.outerEnds[:0]
	clear(in.orderKeys)
	in.orderKeys = in.orderKeys[:0]
	in.orderArena.reset()
	in.orderPerm = in.orderPerm[:0]
}

// buildFromSnapshot scans innerSnap (pruning with inner candidate masks when
// safe), observes SQL join key domains, evaluates j.inner.where, and populates
// in.build + in.scalars with every surviving inner row.
func (in *fileTinJoinInner) buildFromSnapshot(
	p *plan,
	j *planJoin,
	innerSnap *durable.Snapshot,
	w *Workspace,
	memoryBytes int64,
) error {
	in.reset()
	in.numCols = len(j.innerCols)
	in.innerColPos = resize(in.innerColPos, len(p.valuePaths))
	for i := range in.innerColPos {
		in.innerColPos[i] = -1
	}
	for k, col := range j.innerCols {
		if col >= 0 && col < len(in.innerColPos) {
			in.innerColPos[col] = k
		}
	}

	if runtimeSQLJoinComparison(j) && j.innerPath == joinPrimaryKey {
		in.sqlInnerKinds |= 1 << uint(kindString-1)
	}

	in.paths = in.paths[:0]
	in.paths = append(in.paths, j.inner.valuePaths...)
	for _, col := range j.innerCols {
		in.paths = append(in.paths, p.valuePaths[col])
	}

	in.scanWork.heapWorkParent = &w.heapWorkBudget
	in.scanWork.heapWorkTextReserved = 0
	in.scanWork.cancel = w.cancel
	in.scanWork.eval.setWork(&w.heapWorkBudget)
	in.scanWork.eval.bindTo(nil)
	in.scanWork.eval.bindMarks(nil)
	in.scanWork.eval.bindMatches(w.matchQueries)
	in.scanWork.eval.bindCorrelations(w.correlations)
	defer func() {
		in.scanWork.heapWorkParent = nil
		in.scanWork.eval.setWork(nil)
		in.scanWork.eval.bindCorrelations(nil)
		in.scanWork.cancel = nil
	}()

	var masks []store.Mask
	if j.inner.where != nil && !runtimeSQLJoinComparison(j) {
		var err error
		masks, _, err = j.inner.fileCandidateMasksBounded(
			innerSnap, &in.indexSession, &in.scanWork, memoryBytes/4, false,
		)
		if err != nil {
			return err
		}
	}

	in.curJoin = j
	in.curWork = w
	in.curTyped = innerSnap.TypedTupleSchema()
	in.curNeedKeys = j.innerPath == joinPrimaryKey
	in.curBaseCols = len(j.inner.valuePaths)
	in.curObserveDom = runtimeSQLJoinComparison(j) && j.innerPath != joinPrimaryKey
	defer func() {
		in.curJoin = nil
		in.curWork = nil
		in.curTyped = nil
	}()

	var scanErr error
	if masks != nil {
		in.overflow, scanErr = innerSnap.RangeMasksRawBuffer(masks, in.overflow[:0], in.onInnerRow)
	} else {
		in.overflow, scanErr = innerSnap.RangeRawBuffer(in.overflow[:0], in.onInnerRow)
	}
	if scanErr != nil {
		return scanErr
	}
	if err := in.drainInnerBatch(); err != nil {
		return err
	}
	if strictSQLJoinOrigin(j.origin) {
		for i := range in.build.values {
			kind := in.build.values[i].kind
			if kind != kindNull {
				in.sqlInnerKinds |= 1 << uint(kind-1)
			}
		}
	}
	return in.build.index()
}

func (in *fileTinJoinInner) appendInnerRow(key, value []byte) error {
	if err := in.curWork.checkCanceled(); err != nil {
		return err
	}
	var err error
	if in.data, err = durable.AppendRowDocument(in.data, in.curTyped, value); err != nil {
		return err
	}
	in.ends = append(in.ends, len(in.data))
	if in.curNeedKeys {
		start := len(in.keyText)
		in.keyText = append(in.keyText, key...)
		in.keys = append(in.keys, byteview.String(in.keyText[start:len(in.keyText):len(in.keyText)]))
	}
	const innerBatchRows = 512
	if len(in.ends) >= innerBatchRows {
		return in.drainInnerBatch()
	}
	return nil
}

func (in *fileTinJoinInner) drainInnerBatch() error {
	rows := len(in.ends)
	if rows == 0 {
		return nil
	}
	j := in.curJoin
	w := in.curWork
	ctx, err := in.extractInnerBatch(j, in.curBaseCols, rows)
	if err != nil {
		return err
	}
	if in.curObserveDom {
		for row := 0; row < rows; row++ {
			kind := ctx.values[j.innerPath][row].kind
			if kind != kindNull {
				in.sqlInnerKinds |= 1 << uint(kind-1)
			}
		}
	}
	for row := 0; row < rows; row++ {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return err
		}
		if j.inner.where != nil {
			if !j.inner.where.eval(ctx.values, row, &in.scanWork.eval) {
				if err := in.scanWork.eval.firstError(); err != nil {
					return err
				}
				continue
			}
			if err := in.scanWork.eval.firstError(); err != nil {
				return err
			}
		}
		var keyCell scalar
		if in.curNeedKeys {
			keyCell = scalar{kind: kindString, sval: in.keys[row]}
		} else {
			keyCell = ctx.values[j.innerPath][row]
		}
		if keyCell.kind == kindNull {
			continue
		}
		ownedKey := ownScalar(keyCell, &in.arena)
		rowNum := len(in.build.values)
		if err := in.build.add(ownedKey, store.Location{Chunk: uint32(rowNum)}); err != nil {
			return err
		}
		for k := 0; k < in.numCols; k++ {
			val := ctx.values[in.curBaseCols+k][row]
			in.scalars = append(in.scalars, ownScalar(val, &in.arena))
		}
	}
	in.data = in.data[:0]
	in.ends = in.ends[:0]
	clear(in.keys)
	in.keys = in.keys[:0]
	in.keyText = in.keyText[:0]
	return nil
}

func (in *fileTinJoinInner) extractInnerBatch(
	j *planJoin,
	baseInnerCols int,
	rows int,
) (*execCtx, error) {
	sw := &in.scanWork
	ctx := &sw.ctx
	allTopLevel := len(in.paths) > 0
	for i := range in.paths {
		if _, ok := rawTopLevelPathName(in.paths[i]); !ok {
			allTopLevel = false
			break
		}
	}
	if allTopLevel {
		sw.raws = resize(sw.raws, len(in.paths))
		for col := range in.paths {
			raws := resize(sw.raws[col], rows)
			clear(raws)
			sw.raws[col] = raws
		}
		rawOK := true
		start := 0
		for row, end := range in.ends {
			if !rawTopLevelScalars(in.data[start:end], in.paths, sw.raws, row) {
				rawOK = false
				break
			}
			start = end
		}
		if rawOK {
			ctx.s, ctx.rows = nil, rows
			ctx.values = resize(ctx.values, len(in.paths))
			need := 0
			for col := range in.paths {
				esc, err := escapedTextBytesCancelable(sw.raws[col], sw.cancel)
				if err != nil {
					return nil, err
				}
				need += esc
			}
			if err := sw.admitDecodedText(need); err != nil {
				return nil, err
			}
			sw.text = sw.text[:0]
			if cap(sw.text) < need {
				sw.text = make([]byte, 0, growCap(cap(sw.text), need))
			}
			for col := range in.paths {
				vals := resize(ctx.values[col], rows)
				raws := sw.raws[col]
				for row := 0; row < rows; row++ {
					vals[row] = classifyRawInto(raws[row], &sw.text)
				}
				ctx.values[col] = vals
			}
			return ctx, nil
		}
	}

	// Segment fallback for nested JSON pointers or escaped keys.
	in.docs.Reset()
	start := 0
	for _, end := range in.ends {
		if _, err := in.docs.Append(in.data[start:end]); err != nil {
			return nil, err
		}
		start = end
	}
	ctx.s, ctx.rows = &in.docs, in.docs.Len()
	ctx.values = resize(ctx.values, len(in.paths))
	sw.raws = resize(sw.raws, len(in.paths))
	for col := range in.paths {
		raws := resize(sw.raws[col], rows)
		clear(raws)
		sw.raws[col] = raws
		path := &in.paths[col]
		for row := 0; row < rows; row++ {
			doc := in.docs.Doc(row)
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
	for col := range in.paths {
		esc, err := escapedTextBytesCancelable(sw.raws[col], sw.cancel)
		if err != nil {
			return nil, err
		}
		need += esc
	}
	if err := sw.admitDecodedText(need); err != nil {
		return nil, err
	}
	sw.text = sw.text[:0]
	if cap(sw.text) < need {
		sw.text = make([]byte, 0, growCap(cap(sw.text), need))
	}
	for col := range in.paths {
		vals := resize(ctx.values[col], rows)
		raws := sw.raws[col]
		for row := 0; row < rows; row++ {
			vals[row] = classifyRawInto(raws[row], &sw.text)
		}
		ctx.values[col] = vals
	}
	_ = baseInnerCols
	return ctx, nil
}

func (in *fileTinJoinInner) checkSQLOuterDomain(
	cell scalar,
	j *planJoin,
) error {
	if !strictSQLJoinOrigin(j.origin) || cell.kind == kindNull || in.sqlInnerKinds == 0 {
		return nil
	}
	leftBit := uint8(1 << uint(cell.kind-1))
	if cell.kind != kindContainer && in.sqlInnerKinds == leftBit {
		return nil
	}
	// Delegate to joinBinding's exact diagnostic error builder.
	b := joinBinding{sqlInnerKinds: in.sqlInnerKinds}
	return b.sqlComparisonError(cell, j.slot, j.origin)
}

// findDrivingMatchSlot returns the first predMatch slot in pd (and its value
// column) on the driving WHERE, or (-1, -1) if none exists.
func findDrivingMatchSlot(pd *compiledPredicate) (slot, col int) {
	if pd == nil {
		return -1, -1
	}
	if pd.kind == predMatch {
		return pd.slot, pd.col
	}
	for _, kid := range pd.kids {
		if s, c := findDrivingMatchSlot(kid); s >= 0 {
			return s, c
		}
	}
	return -1, -1
}

// runFileTinJoined executes a 2-table legacy physical join whose driving table
// carries a durable TIN ==> predicate directly against the durable catalog
// cut, pushing ==> (and ORDER BY SCORE() DESC LIMIT K when eligible) down onto
// the driving table's TinBuild BEFORE joining against the inner table.
func (p *plan) runFileTinJoined(
	e *Exec,
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
	n normalizedFileOptions,
	stats ExecStats,
) error {
	w := &e.Workspace
	if err := w.checkCanceled(); err != nil {
		return err
	}
	if len(p.joins) != 1 || p.fanOutJoin != 0 {
		return fmt.Errorf("query: durable TIN join requires a single fan-out join clause")
	}
	j := &p.joins[0]
	innerSnap, ok := catalog.Table(j.collection)
	if !ok {
		return fmt.Errorf(
			"query: join: table %q is not in the database snapshot",
			j.collection,
		)
	}
	if innerSnap == nil {
		return fmt.Errorf(
			"query: join: table %q has no durable snapshot",
			j.collection,
		)
	}

	if p.tinTopK.set && p.tinTopK.forJoin && p.tinTopK.limit == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return err
		}
		e.Result.tinScores = e.Result.tinScores[:0]
		e.Result.tinScoresActive = true
		e.Result.tinSkipOffset = 0
		w.tinTopKPlan = p
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return nil
	}

	t := e.tinFileScratch()
	in := t.tinJoinInner()
	if err := in.buildFromSnapshot(p, j, innerSnap, w, n.memoryBytes); err != nil {
		return err
	}

	if err := prepareResult(&e.Result, p, 0); err != nil {
		return err
	}
	e.Result.tinScores = e.Result.tinScores[:0]
	e.Result.tinScoresActive = false
	e.Result.tinSkipOffset = 0

	// For an INNER JOIN whose inner side has zero surviving rows (and no
	// inner key domains that could trigger a SQL type error), no pair can
	// ever match; return empty immediately without scanning outer rows.
	if !j.left && len(in.build.values) == 0 && in.sqlInnerKinds == 0 {
		e.Result.tinScoresActive = true
		if p.tinTopK.set && p.tinTopK.forJoin {
			w.tinTopKPlan = p
		}
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return nil
	}

	t.work.heapWorkParent = &w.heapWorkBudget
	t.work.heapWorkTextReserved = 0
	t.work.cancel = e.Options.Cancel
	t.work.eval.setWork(&w.heapWorkBudget)
	t.work.eval.bindTo(nil)
	t.work.eval.bindMarks(nil)
	t.work.eval.bindMatches(w.matchQueries)
	t.work.eval.bindCorrelations(w.correlations)
	defer func() {
		t.work.heapWorkParent = nil
		t.work.eval.setWork(nil)
		t.work.eval.bindCorrelations(nil)
		t.work.cancel = nil
	}()

	maxBatchBytes := max(n.batchBytes, n.memoryBytes/2)
	if maxBatchBytes <= 0 {
		maxBatchBytes = 16 << 20
	}

	// Path A: Block-Max WAND Top-K pushdown for ORDER BY SCORE() DESC LIMIT K.
	if p.tinTopK.set && p.tinTopK.forJoin && p.tinTopK.desc && p.tinTopK.limit > 0 {
		handled, err := p.tryRunFileTinJoinedTopK(e, t, in, j, snapshot, maxBatchBytes, stats)
		if err != nil {
			e.Result.abortResult()
			return err
		}
		if handled {
			return nil
		}
		// Declined (e.g. < 4 rows in outer table or slots unavailable): reset
		// partial output and run the exact full outer scan below.
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return err
		}
		e.Result.tinScores = e.Result.tinScores[:0]
		e.Result.tinScoresActive = false
		e.Result.tinSkipOffset = 0
	}

	// Path B: Full matching outer scan + inner hash join (handles tiny tables,
	// non-Top-K ORDER BY, SCORE() ASC, unlimited joins, and non-SCORE() joins).
	if err := p.runFileTinJoinedFull(e, t, in, j, snapshot, maxBatchBytes, stats); err != nil {
		e.Result.abortResult()
		return err
	}
	return nil
}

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
		if err := w.checkCanceled(); err != nil {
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
	matchSlot, matchCol := findDrivingMatchSlot(p.where)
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
		foundMatch, hasResidual := classifyTinWhere(p.where, findPredMatchNode(p.where, matchSlot), true)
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
			ctx, err := extractOuterJoinBatch(p, j, &t.work, &in.outerDocs, in.outerData, in.outerEnds, -1)
			if err != nil {
				return err
			}
			for row := 0; row < rows; row++ {
				if e.Result.RowCount >= pairCap {
					stopLimit = true
					break
				}
				if err := cancellationCheckpoint(w.cancel, row); err != nil {
					return err
				}
				if p.where != nil {
					if !evalResidualPred(&t.work.eval, p.where, -1, j.slot, ctx.values, row) {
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
			if err := w.checkCanceled(); err != nil {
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
		if err := sortFileTinJoinedResult(&e.Result, p, in, w.cancel); err != nil {
			return err
		}
	}
	if p.hasLimit && e.Result.RowCount > p.limit {
		truncateResultRows(&e.Result, p.limit)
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

func findPredMatchNode(pd *compiledPredicate, slot int) *compiledPredicate {
	if pd == nil {
		return nil
	}
	if pd.kind == predMatch && pd.slot == slot {
		return pd
	}
	for _, kid := range pd.kids {
		if found := findPredMatchNode(kid, slot); found != nil {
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
	ctx, err := extractOuterJoinBatch(p, j, &t.work, &t.docs, t.data, t.ends, skipVal)
	if err != nil {
		return err
	}
	for at, fr := range t.fetched {
		if result.RowCount >= pairCap {
			break
		}
		if err := cancellationCheckpoint(t.work.cancel, at); err != nil {
			return err
		}
		if evalResidual {
			if !evalResidualPred(&t.work.eval, p.where, matchSlot, j.slot, ctx.values, fr.idx) {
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
func extractOuterJoinBatch(
	p *plan,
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

func sortFileTinJoinedResult(result *Result, p *plan, in *fileTinJoinInner, cancel *CancelFlag) error {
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
	if err := cancellationError(cancel); err != nil {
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

func truncateResultRows(result *Result, limit int) {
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
