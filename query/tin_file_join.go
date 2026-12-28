package query

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/tin"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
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
		in.arena.enableOffHeap()
		in.orderArena.enableOffHeap()
		in.onInnerRow = in.appendInnerRow
		t.joinInner = in
	}
	return t.joinInner
}

func (t *fileTinScratch) release() {
	if t == nil || t.joinInner == nil {
		return
	}
	t.joinInner.arena.release()
	t.joinInner.orderArena.release()
	t.joinInner = nil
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

	if j.runtimeSQLJoinComparison() && j.innerPath == joinPrimaryKey {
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
	if j.inner.where != nil && !j.runtimeSQLJoinComparison() {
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
	in.curObserveDom = j.runtimeSQLJoinComparison() && j.innerPath != joinPrimaryKey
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
	if err := in.curWork.cancel.err(); err != nil {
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
		if err := w.cancel.checkpoint(row); err != nil {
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
func (pd *compiledPredicate) findDrivingMatchSlot() (slot, col int) {
	if pd == nil {
		return -1, -1
	}
	if pd.kind == predMatch {
		return pd.slot, pd.col
	}
	for _, kid := range pd.kids {
		if s, c := kid.findDrivingMatchSlot(); s >= 0 {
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
	if err := w.cancel.err(); err != nil {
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
		if err := e.Result.prepare(p, 0); err != nil {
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

	if err := e.Result.prepare(p, 0); err != nil {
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
		if err := e.Result.prepare(p, 0); err != nil {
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
