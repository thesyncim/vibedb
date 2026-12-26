package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"io"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func (s *stmt) tryExecVRS1Query(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.query == nil || s.conn == nil || s.conn.db == nil || s.conn.pointRead != nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.clock.depth != 0 ||
		s.mutationCTE || s.mutation != nil || s.explain || s.referencesGraph ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.views != nil || s.conn.exec.Options.Graph != nil ||
		(s.conn.db.wasmFuncs != nil && s.conn.db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		len(s.tree.Select.From) != 1 || s.tree.Select.From[0].Kind != sqlast.RelationTable {
		return nil, false, nil
	}
	tableName := s.tree.Select.From[0].Name
	c := s.conn
	vc := s.vrs1Cache
	var (
		t             *table
		col           *durable.Table
		meta          *tableMeta
		idx           *durable.TableVRS1Index
		delta         *durable.VRS1DeltaOverlay
		hasLive       bool
		needAutoBuild bool
		fastHit       bool
	)
	// Wait-free fast path: skip c.db.mu.RLock() and map lookup when the
	// published catalogLayoutEpoch pointer matches the cached table cut.
	if vc != nil && !c.db.closedAtomic.Load() {
		if curEpoch := c.db.layoutEpoch.Load(); curEpoch != nil && curEpoch == vc.cachedLayoutEpoch && vc.cachedCol != nil {
			if !vc.eligible {
				return nil, false, nil
			}
			col = vc.cachedCol
			meta = vc.meta
			idx, delta, hasLive = col.AttachedVRS1LiveWithDelta()
			if !hasLive && c.copiesColumns(meta) && col.Len() >= vrs1AutoBuildMinRows {
				needAutoBuild = true
			}
			fastHit = true
		}
	}
	if !fastHit {
		c.db.mu.RLock()
		curEpoch := c.db.layoutEpoch.Load()
		t = c.db.tables[tableName]
		if t == nil || t.collection == nil || t.meta == nil || !t.meta.tableCaps().Has(TableCapNotMatView|TableCapPopulated) {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		col = t.collection
		meta = t.meta
		idx, delta, hasLive = col.AttachedVRS1LiveWithDelta()
		if !hasLive && c.copiesColumns(meta) && col.Len() >= vrs1AutoBuildMinRows {
			needAutoBuild = true
		}
		c.db.mu.RUnlock()
		if vc != nil && vc.meta == meta && curEpoch != nil {
			vc.cachedLayoutEpoch = curEpoch
			vc.cachedCol = col
		}
	}

	if !hasLive && !needAutoBuild {
		return nil, false, nil
	}
	var schema *durable.TypedTupleSchema
	var pkCol int
	var plan vrs1QueryPlan
	if vc != nil && vc.meta == meta {
		if !vc.eligible {
			return nil, false, nil
		}
		schema, pkCol, plan = vc.schema, vc.pkCol, vc.plan
	} else {
		if t == nil {
			c.db.mu.RLock()
			curEpoch := c.db.layoutEpoch.Load()
			t = c.db.tables[tableName]
			if t == nil || t.collection == nil || t.meta != meta {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
			c.db.mu.RUnlock()
			_ = curEpoch
		}
		compiledSchema, compiledPK, colNames, ok := compileTableVRS1Schema(meta)
		if !ok {
			s.vrs1Cache = &stmtVRS1Cache{meta: meta, cachedLayoutEpoch: c.db.layoutEpoch.Load(), cachedCol: col, eligible: false}
			return nil, false, nil
		}
		matchedPlan, matched := s.matchVRS1Query(t, compiledSchema, compiledPK, colNames)
		if !matched {
			s.vrs1Cache = &stmtVRS1Cache{meta: meta, cachedLayoutEpoch: c.db.layoutEpoch.Load(), cachedCol: col, eligible: false}
			return nil, false, nil
		}
		vc = &stmtVRS1Cache{
			meta:     meta,
			schema:   compiledSchema,
			pkCol:    compiledPK,
			colNames: colNames,
			plan:     matchedPlan,
			eligible: true,
		}
		s.vrs1Cache = vc
		schema, pkCol, plan = compiledSchema, compiledPK, matchedPlan
	}

	// Enforce identical validation & RBAC contract as queryRowsCandidates.
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		clear(args)
		return nil, true, err
	}
	if err := c.usable(ctx); err != nil {
		clear(args)
		return nil, true, err
	}
	if c.open {
		clear(args)
		return nil, true, errCursorOpen()
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return nil, true, err
	}

	if plan.shape == vrs1ShapeCountAll {
		if n := col.Len(); n <= uint64(math.MaxInt64) {
			clear(args)
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 1)
			r.countVal = int64(n)
			c.open = true
			return r, true, nil
		}
		return nil, false, nil
	}

	if idx == nil {
		var err error
		if idx, delta, err = col.BuildVRS1(schema, pkCol); err != nil {
			return nil, false, nil
		}
	}

	// Defer single non-PK equality COUNT(*) to an attached fresh AutoSidecar
	// BSI/dict index, which avoids a full VRS1 column scan.
	if delta == nil && vrs1ShouldDeferToAutoSidecar(col, meta, idx, plan) {
		return nil, false, nil
	}

	switch plan.shape {
	case vrs1ShapeCountAll:
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, 1)
		if delta != nil {
			r.countVal = int64(delta.EffectiveRowCount)
		} else {
			r.countVal = int64(idx.RowCount)
		}
		c.open = true
		return r, true, nil

	case vrs1ShapePointPK:
		pkVal, ok := extractVRS1Int64Operand(plan.pkOp1, args)
		if vrs1OperandIsNull(plan.pkOp1, args) {
			clear(args)
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		if !ok || idx.PKCol < 0 {
			return nil, false, nil
		}
		if delta != nil {
			// The table itself finds one row by key in less time than it takes
			// to look through the changes.
			return nil, false, nil
		}
		var row int
		var found bool
		if vc.ensureFactCache(idx) == nil && vc.ensureDensePK(idx) {
			row, found = vc.lookupDensePK(pkVal)
		} else {
			var err error
			row, found, err = idx.LookupInt64Key(pkVal)
			if err != nil {
				return nil, false, nil
			}
		}
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		if !found {
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		r.reset(c, s, idx, plan, row, row+1)
		if vc.ensureFactCache(idx) == nil {
			r.cachedCols = vc.projCols
			if cc, err := vc.ensureProjCells(idx); err == nil && len(cc) == len(vc.projCols) {
				r.cachedCells = cc
			}
		}
		if err := r.preparePoint(idx); err != nil {
			r.releaseToPool()
			return nil, false, nil
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeRangePK:
		if vrs1OperandIsNull(plan.pkOp1, args) || vrs1OperandIsNull(plan.pkOp2, args) {
			clear(args)
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 0)
			c.open = true
			return r, true, nil
		}
		loVal, ok1 := extractVRS1Int64Operand(plan.pkOp1, args)
		hiVal, ok2 := extractVRS1Int64Operand(plan.pkOp2, args)
		if !ok1 || !ok2 || idx.PKCol < 0 {
			return nil, false, nil
		}
		var lo, hi int
		if delta == nil && vc.ensureFactCache(idx) == nil && vc.ensureDensePK(idx) {
			lo, hi = vc.lookupDensePKRange(loVal, hiVal)
		} else {
			var err error
			lo, hi, err = idx.LookupInt64Range(loVal, hiVal)
			if err != nil {
				return nil, false, nil
			}
		}
		clear(args)
		r := vrs1RowsPool.Get().(*vrs1Rows)
		if delta != nil {
			r.reset(c, s, idx, plan, 0, 0)
			if err := r.prepareRangeDelta(idx, delta, lo, hi, loVal, hiVal, plan.hasOrder && plan.orderDesc); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
			c.open = true
			return r, true, nil
		}
		r.reset(c, s, idx, plan, lo, hi)
		r.reverseSeq = plan.hasOrder && plan.orderDesc
		if lo < hi {
			if vc.ensureFactCache(idx) == nil {
				r.cachedCols = vc.projCols
				if cc, err := vc.ensureProjCells(idx); err == nil && len(cc) == len(vc.projCols) {
					r.cachedCells = cc
				}
			}
			if err := r.prepareColumns(idx); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeScan:
		var limit int64
		if plan.hasLimit {
			if vrs1OperandIsNull(plan.limitOp, args) {
				clear(args)
				r := vrs1RowsPool.Get().(*vrs1Rows)
				r.reset(c, s, idx, plan, 0, 0)
				c.open = true
				return r, true, nil
			}
			var ok bool
			limit, ok = extractVRS1Int64Operand(plan.limitOp, args)
			if !ok || limit < 0 {
				return nil, false, nil
			}
		}
		clear(args)
		if delta != nil {
			r := vrs1RowsPool.Get().(*vrs1Rows)
			r.reset(c, s, idx, plan, 0, 0)
			if err := r.prepareScanDelta(idx, delta, plan.hasLimit, limit); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
			c.open = true
			return r, true, nil
		}
		end := idx.RowCount
		if plan.hasLimit && limit < int64(end) {
			end = int(limit)
		}
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, end)
		if end > 0 {
			if vc.ensureFactCache(idx) == nil {
				r.cachedCols = vc.projCols
				if cc, err := vc.ensureProjCells(idx); err == nil && len(cc) == len(vc.projCols) {
					r.cachedCells = cc
				}
			}
			if err := r.prepareColumns(idx); err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
		}
		c.open = true
		return r, true, nil

	case vrs1ShapeFilterScan, vrs1ShapeOrderLimit, vrs1ShapeAgg:
		var limit int64 = -1
		if plan.hasLimit {
			if vrs1OperandIsNull(plan.limitOp, args) {
				clear(args)
				r := vrs1RowsPool.Get().(*vrs1Rows)
				r.reset(c, s, idx, plan, 0, 0)
				c.open = true
				return r, true, nil
			}
			var ok bool
			limit, ok = extractVRS1Int64Operand(plan.limitOp, args)
			if !ok || limit < 0 {
				return nil, false, nil
			}
		}
		r := vrs1RowsPool.Get().(*vrs1Rows)
		r.reset(c, s, idx, plan, 0, 0)
		var stackPreds [vrs1MaxInlinePreds]vrs1BoundPred
		var predsBuf []vrs1BoundPred
		if len(plan.preds) <= len(stackPreds) {
			predsBuf = stackPreds[:0]
		} else {
			predsBuf = make([]vrs1BoundPred, 0, len(plan.preds))
		}
		preds, alwaysNone, ok := vrs1BindPredicates(plan.preds, args, predsBuf, r)
		if !ok {
			r.releaseToPool()
			return nil, false, nil
		}
		if err := r.execExtended(vc, idx, delta, plan, preds, alwaysNone, limit); err != nil {
			r.releaseToPool()
			return nil, false, nil
		}
		clear(args)
		c.open = true
		return r, true, nil

	default:
		return nil, false, nil
	}
}

func errCursorOpen() error {
	return ErrCursorOpen
}

var vrs1RowsPool = sync.Pool{New: func() any { return new(vrs1Rows) }}

type vrs1ColBuf struct {
	kind   durable.TypedColumnKind
	nulls  []byte
	ints   []int64
	floats []float64
	bools  []bool
	tBytes []byte
	tSpans [][]byte
}

// vrs1Rows serves SELECT results straight out of a validated CompactVRT1Stripe
// with zero JSON decoding/encoding and pooled column projection buffers.
type vrs1Rows struct {
	conn     *conn
	stmt     *stmt
	idx      *durable.TableVRS1Index
	plan     vrs1QueryPlan
	cur      int
	end      int
	closed   bool
	isPoint  bool
	isAgg    bool
	countVal int64
	scratch  storeio.VRT1StripeScratch
	cols     []vrs1ColBuf
	workCols []vrs1ColBuf
	workMap  []int // VRS1 schema col ordinal -> index in workCols

	// Row selection / order state.
	useRowList bool
	rowList    []int
	reverseSeq bool // sequential [end-1 .. cur] when PK DESC shortcut fires

	// Late-materialized columns for small LIMIT K (indexed by result ordinal r.cur).
	lateMat  bool
	lateMask []bool // len == len(projCols)
	lateInts [][]int64
	lateTxts [][][]byte
	lateBufs [][]byte // flat arena per late-mat text col
	lateNuls [][]bool

	// Top-K reusable heaps.
	heapI64   []vrs1TopKI64
	heapF64   []vrs1TopKF64
	orderHeap []vrs1OrderEntry

	// IN-list reusable slices.
	inI64 []int64
	inF64 []float64
	inBol []bool
	inStr []string

	// Aggregate / GROUP BY flat pointer-free buffers.
	numAggOutputs  int
	numGroups      int
	groupKeys      []vrs1GroupKey
	groupTextArena []byte
	groupSlots     []vrs1GroupSlot
	groupMask      uint64
	hasNullGroup   bool
	nullGroupIdx   int
	groupAggs      []vrs1AggAcc // flat [g*numAggOutputs + a]
	groupOrder     []int
	groupTextCol   int // index in workCols holding text bytes for text GROUP BY/MIN/MAX
	aggWorkIdx     []int
	aggGroupCol    int // index in workCols holding GROUP BY key column
	aggErr         error
	boolGroupIdx   [2]int // direct slots for bool GROUP BY
	// Generation-stamped direct lookup table for int64 GROUP BY keys in [0, vrs1DirectGroupCap).
	// Resets in O(1) by incrementing groupDirectGen.
	groupDirectIdx []int32
	groupDirectGen []uint32
	groupDirectSum []int64
	groupDirectCnt []int64
	groupDirectCur uint32

	pointTxt            [][]byte
	pointInt            []int64
	pointNul            []bool
	pointFlt            []float64
	pointBol            []bool
	pointFromCache      bool
	workFromCache       bool
	workBorrowedMask    uint64
	colBorrowedMask     uint64
	colOverflowBorrowed bool
	cachedCols          []vrs1ColBuf
	cachedCells         [][]query.Cell

	// Reusable flat scratch for exprjit execution.
	jitHashKeys   []int64
	jitHashSums   []int64
	jitHashCounts []uint64
	jitOutIdx     []uint32
	jitNodes      [exprjit.MaxOps]exprjit.Node
}

func (r *vrs1Rows) clearBorrowed() {
	r.cachedCols = nil
	r.cachedCells = nil
	if r.workFromCache {
		if len(r.workCols) > 64 {
			clear(r.workCols)
		} else {
			m := r.workBorrowedMask
			for wi := range r.workCols {
				if (m & (1 << uint(wi))) != 0 {
					r.workCols[wi] = vrs1ColBuf{}
				}
			}
		}
		r.workBorrowedMask = 0
		r.workFromCache = false
	}
	if r.colOverflowBorrowed {
		clear(r.cols)
		r.colOverflowBorrowed = false
		r.colBorrowedMask = 0
	} else if r.colBorrowedMask != 0 {
		m := r.colBorrowedMask
		for i := range r.cols {
			if (m & (1 << uint(i))) != 0 {
				r.cols[i] = vrs1ColBuf{}
			}
		}
		r.colBorrowedMask = 0
	}
	if r.pointFromCache {
		clear(r.pointTxt)
		r.pointFromCache = false
	}
}

func (r *vrs1Rows) reset(c *conn, s *stmt, idx *durable.TableVRS1Index, plan vrs1QueryPlan, start, end int) {
	r.conn = c
	r.stmt = s
	r.idx = idx
	r.plan = plan
	r.cur = start
	r.end = end
	r.closed = false
	r.isPoint = false
	r.isAgg = false
	r.countVal = 0
	r.useRowList = false
	r.reverseSeq = false
	r.lateMat = false
	r.aggErr = nil
	r.rowList = r.rowList[:0]
	r.groupOrder = r.groupOrder[:0]
	r.clearBorrowed()
}

func (r *vrs1Rows) releaseToPool() {
	r.closed = true
	if r.conn != nil {
		r.conn.open = false
	}
	r.conn = nil
	r.stmt = nil
	r.idx = nil
	r.clearBorrowed()
	vrs1RowsPool.Put(r)
}

func (r *vrs1Rows) loadWorkCol(idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind) (int, error) {
	for i, existing := range r.workMap {
		if existing == col {
			return i, nil
		}
	}
	slot := len(r.workMap)
	r.workMap = append(r.workMap, col)
	if cap(r.workCols) <= slot {
		r.workCols = append(r.workCols, vrs1ColBuf{})
	} else {
		r.workCols = r.workCols[:slot+1]
	}
	cb := &r.workCols[slot]
	cb.kind = kind
	var err error
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
	case durable.TypedColFloat64:
		cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
	case durable.TypedColBool:
		cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
	case durable.TypedColText:
		cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &r.scratch)
	default:
		return -1, durable.ErrTableVRS1Schema
	}
	if err != nil {
		return -1, err
	}
	return slot, nil
}

func (r *vrs1Rows) execExtended(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, preds []vrs1BoundPred, alwaysNone bool, limit int64) error {
	r.workMap = r.workMap[:0]
	r.workCols = r.workCols[:0]

	if plan.shape == vrs1ShapeAgg {
		return r.execAgg(vc, idx, delta, plan, preds, alwaysNone, limit)
	}

	if alwaysNone || (plan.hasLimit && limit == 0) {
		r.cur, r.end = 0, 0
		return nil
	}

	lo, hi, err := narrowPKRange(idx, preds)
	if err != nil {
		return err
	}
	if lo >= hi && delta == nil {
		r.cur, r.end = 0, 0
		return nil
	}

	// Count remaining active (non-PK-consumed) predicates and load only their columns.
	activePreds := 0
	for i := range preds {
		if preds[i].skip {
			continue
		}
		activePreds++
		slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
		if err != nil {
			return err
		}
		preds[i].bufIdx = slot
	}

	// Fast PK-ordered shortcut: rows inside VRS1 are already sorted ascending by pkCol.
	if delta == nil && plan.hasOrder && idx.PKCol >= 0 && plan.orderCol == idx.PKCol && activePreds == 0 {
		if plan.hasLimit && limit > 0 && limit <= vrs1LateMatLimitCap && int(limit)*4 < hi-lo {
			k := int(limit)
			rows := r.rowList[:0]
			if cap(rows) < k {
				rows = make([]int, k)
			} else {
				rows = rows[:k]
			}
			if plan.orderDesc {
				for i := range k {
					rows[i] = hi - 1 - i
				}
			} else {
				for i := range k {
					rows[i] = lo + i
				}
			}
			r.rowList = rows
			r.useRowList = true
			r.cur, r.end = 0, k
			return r.prepareSelectedOutput(idx, plan, rows)
		}
		if plan.orderDesc {
			start := lo
			if plan.hasLimit && limit < int64(hi-lo) {
				start = hi - int(limit)
			}
			r.cur, r.end = start, hi
			r.reverseSeq = true
		} else {
			end := hi
			if plan.hasLimit && limit < int64(hi-lo) {
				end = lo + int(limit)
			}
			r.cur, r.end = lo, end
			r.reverseSeq = false
		}
		return r.prepareColumns(idx)
	}

	// FilterScan without ORDER BY.
	if !plan.hasOrder {
		if delta == nil && activePreds == 0 {
			end := hi
			if plan.hasLimit && limit < int64(hi-lo) {
				end = lo + int(limit)
			}
			r.cur, r.end = lo, end
			return r.prepareColumns(idx)
		}
		if delta == nil && !plan.hasLimit && activePreds > 0 {
			if jRows, handled, jErr := r.tryExecVRS1FilterJIT(vc, idx, delta, preds, lo, hi); jErr == nil && handled {
				r.rowList = jRows
				r.useRowList = true
				r.cur, r.end = 0, len(jRows)
				if len(jRows) == 0 {
					return nil
				}
				return r.prepareSelectedOutput(idx, plan, jRows)
			}
		}
		rows := r.rowList[:0]
		for row := lo; row < hi; row++ {
			if delta.BaseDead(row) {
				continue
			}
			if activePreds == 0 || r.rowMatches(preds, row) {
				rows = append(rows, row)
				if plan.hasLimit && int64(len(rows)) >= limit {
					break
				}
			}
		}
		if delta != nil && (!plan.hasLimit || int64(len(rows)) < limit) {
			for dr := range delta.RowCount {
				if delta.RowDead(dr) {
					continue
				}
				if (lo != 0 || hi != idx.RowCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
					continue
				}
				if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
					continue
				}
				rows = append(rows, idx.RowCount+dr)
				if plan.hasLimit && int64(len(rows)) >= limit {
					break
				}
			}
		}
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		if delta != nil {
			return r.prepareTaggedRowOutput(idx, delta, plan, rows)
		}
		return r.prepareSelectedOutput(idx, plan, rows)
	}

	// ORDER BY <col> [ASC|DESC] [NULLS FIRST|LAST] [LIMIT K].
	orderSlot, err := r.loadCachedOrWorkCol(vc, idx, plan.orderCol, plan.orderKind)
	if err != nil {
		return err
	}
	orderCB := &r.workCols[orderSlot]
	hasNulls := len(orderCB.nulls) != 0

	// Live DynamicTopKScanner over cached block zone maps (int64, timestamp,
	// float64 with PG NaN ordering, and dict-encoded text; nullable or not),
	// late-materializing payload columns strictly for the K winners.
	if delta == nil && activePreds == 0 && lo == 0 && hi == idx.RowCount && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		if handled, tkErr := r.tryExecVRS1DynamicTopK(vc, idx, plan, lo, hi, int(limit)); tkErr != nil {
			return tkErr
		} else if handled {
			return nil
		}
	}

	// Ultra-fast non-null, no-filter Top-K path for int64 / float64.
	if delta == nil && activePreds == 0 && !hasNulls && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		k := int(limit)
		if plan.orderKind == durable.TypedColInt64 || plan.orderKind == durable.TypedColTimestamp {
			rows := r.topKInt64NoNull(orderCB.ints, lo, hi, k, plan.orderDesc)
			r.rowList = rows
			r.useRowList = true
			r.cur, r.end = 0, len(rows)
			return r.prepareSelectedOutput(idx, plan, rows)
		}
		if plan.orderKind == durable.TypedColFloat64 {
			rows := r.topKFloat64NoNull(orderCB.floats, lo, hi, k, plan.orderDesc)
			r.rowList = rows
			r.useRowList = true
			r.cur, r.end = 0, len(rows)
			return r.prepareSelectedOutput(idx, plan, rows)
		}
	}

	if delta != nil && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		rows := r.topKWithDelta(idx, delta, plan, preds, activePreds, orderCB, lo, hi, int(limit))
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		return r.prepareTaggedRowOutput(idx, delta, plan, rows)
	}

	// Delta-aware ORDER BY path: collect live tagged rows, sort, limit, materialize.
	if delta != nil {
		rows := r.rowList[:0]
		for row := lo; row < hi; row++ {
			if delta.BaseDead(row) {
				continue
			}
			if activePreds == 0 || r.rowMatches(preds, row) {
				rows = append(rows, row)
			}
		}
		for dr := range delta.RowCount {
			if delta.RowDead(dr) {
				continue
			}
			if (lo != 0 || hi != idx.RowCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
				continue
			}
			if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
				continue
			}
			rows = append(rows, idx.RowCount+dr)
		}
		baseCount := idx.RowCount
		orderColIdx := plan.orderCol
		slices.SortFunc(rows, func(a, b int) int {
			return vrs1CompareTaggedOrder(a, b, baseCount, orderCB, delta, orderColIdx, plan.orderDesc, plan.orderNullsFirst)
		})
		if plan.hasLimit && limit >= 0 && int64(len(rows)) > limit {
			rows = rows[:int(limit)]
		}
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		return r.prepareTaggedRowOutput(idx, delta, plan, rows)
	}

	// General Top-K heap when LIMIT K is smaller than range, else full sort.
	if plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		k := int(limit)
		h := r.orderHeap[:0]
		if cap(h) < k {
			h = make([]vrs1OrderEntry, 0, k)
		}
		for row := lo; row < hi; row++ {
			if activePreds > 0 && !r.rowMatches(preds, row) {
				continue
			}
			isNull := hasNulls && (orderCB.nulls[row>>3]&(1<<(uint(row)&7))) != 0
			cand := vrs1OrderEntry{row: row, isNull: isNull}
			if len(h) < k {
				h = append(h, cand)
				if len(h) == k {
					for i := k/2 - 1; i >= 0; i-- {
						vrs1OrderHeapSiftDown(h, i, orderCB, plan.orderDesc, plan.orderNullsFirst)
					}
				}
				continue
			}
			// h[0] is the worst element among the current top-K.
			if vrs1CompareOrderEntry(cand, h[0], orderCB, plan.orderDesc, plan.orderNullsFirst) < 0 {
				h[0] = cand
				vrs1OrderHeapSiftDown(h, 0, orderCB, plan.orderDesc, plan.orderNullsFirst)
			}
		}
		r.orderHeap = h
		slices.SortFunc(h, func(a, b vrs1OrderEntry) int {
			return vrs1CompareOrderEntry(a, b, orderCB, plan.orderDesc, plan.orderNullsFirst)
		})
		rows := r.rowList[:0]
		if cap(rows) < len(h) {
			rows = make([]int, len(h))
		} else {
			rows = rows[:len(h)]
		}
		for i := range h {
			rows[i] = h[i].row
		}
		r.rowList = rows
		r.useRowList = true
		r.cur, r.end = 0, len(rows)
		if len(rows) == 0 {
			return nil
		}
		return r.prepareSelectedOutput(idx, plan, rows)
	}

	// Full sort (no LIMIT or LIMIT >= range).
	rows := r.rowList[:0]
	for row := lo; row < hi; row++ {
		if activePreds == 0 || r.rowMatches(preds, row) {
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, func(a, b int) int {
		aNull := hasNulls && (orderCB.nulls[a>>3]&(1<<(uint(a)&7))) != 0
		bNull := hasNulls && (orderCB.nulls[b>>3]&(1<<(uint(b)&7))) != 0
		return vrs1CompareOrderEntry(vrs1OrderEntry{row: a, isNull: aNull}, vrs1OrderEntry{row: b, isNull: bNull}, orderCB, plan.orderDesc, plan.orderNullsFirst)
	})
	if plan.hasLimit && int64(len(rows)) > limit {
		rows = rows[:int(limit)]
	}
	r.rowList = rows
	r.useRowList = true
	r.cur, r.end = 0, len(rows)
	if len(rows) == 0 {
		return nil
	}
	return r.prepareSelectedOutput(idx, plan, rows)
}

func (r *vrs1Rows) preparePoint(idx *durable.TableVRS1Index) error {
	r.isPoint = true
	n := len(r.plan.projCols)
	if cap(r.pointTxt) < n {
		r.pointTxt = make([][]byte, n)
		r.pointInt = make([]int64, n)
		r.pointNul = make([]bool, n)
		r.pointFlt = make([]float64, n)
		r.pointBol = make([]bool, n)
	} else {
		r.pointTxt = r.pointTxt[:n]
		r.pointInt = r.pointInt[:n]
		r.pointNul = r.pointNul[:n]
		r.pointFlt = r.pointFlt[:n]
		r.pointBol = r.pointBol[:n]
	}
	row := r.cur
	if len(r.cachedCols) == n {
		r.pointFromCache = true
		for i := range r.cachedCols {
			cb := &r.cachedCols[i]
			if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				r.pointNul[i] = true
				continue
			}
			r.pointNul[i] = false
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				r.pointInt[i] = cb.ints[row]
			case durable.TypedColFloat64:
				r.pointFlt[i] = cb.floats[row]
			case durable.TypedColBool:
				r.pointBol[i] = cb.bools[row]
			case durable.TypedColText:
				r.pointTxt[i] = cb.tSpans[row]
			default:
				return durable.ErrTableVRS1Schema
			}
		}
		return nil
	}
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	for i, col := range r.plan.projCols {
		kind := r.plan.colKinds[i]
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v, isNull, err := idx.ReadRowInt64(col, row)
			if err != nil {
				return err
			}
			r.pointInt[i] = v
			r.pointNul[i] = isNull
		case durable.TypedColText:
			raw, isNull, err := idx.ReadRowText(r.pointTxt[i][:0], col, row, &r.scratch)
			if err != nil {
				return err
			}
			r.pointTxt[i] = raw
			r.pointNul[i] = isNull
		case durable.TypedColFloat64:
			cb := &r.cols[i]
			vals, nulls, err := idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
			if err != nil {
				return err
			}
			cb.floats, cb.nulls = vals, nulls
			r.pointNul[i] = len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
			r.pointFlt[i] = vals[row]
		case durable.TypedColBool:
			cb := &r.cols[i]
			vals, nulls, err := idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
			if err != nil {
				return err
			}
			cb.bools, cb.nulls = vals, nulls
			r.pointNul[i] = len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
			r.pointBol[i] = vals[row]
		default:
			return durable.ErrTableVRS1Schema
		}
	}
	return nil
}

func (r *vrs1Rows) prepareColumns(idx *durable.TableVRS1Index) error {
	if len(r.cachedCols) == len(r.plan.projCols) {
		return nil
	}
	n := len(r.plan.projCols)
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	for i, col := range r.plan.projCols {
		kind := r.plan.colKinds[i]
		cb := &r.cols[i]
		cb.kind = kind
		var err error
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
		case durable.TypedColFloat64:
			cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
		case durable.TypedColBool:
			cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
		case durable.TypedColText:
			cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &r.scratch)
		default:
			return durable.ErrTableVRS1Schema
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *vrs1Rows) materializeIntoResult(fr *fastQueryResult) (query.Cursor, error) {
	headers := r.plan.outHeaders
	if r.closed || r.cur >= r.end {
		fr.reset(headers, 0)
		return query.NewResultCursor(&fr.res)
	}
	if r.plan.shape == vrs1ShapeCountAll {
		return fr.setSingleInt64(headers, r.countVal)
	}
	numRows := r.end - r.cur
	numCols := len(headers)
	fr.reset(headers, numRows)
	cols := fr.res.Columns

	if r.isAgg {
		for outRow := range numRows {
			pos := r.cur + outRow
			gi := r.groupOrder[pos]
			base := gi * r.numAggOutputs
			for i := range numCols {
				if i >= r.numAggOutputs {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				ao := r.plan.aggOutputs[i]
				if ao.agg == sqlast.AggNone {
					k := &r.groupKeys[gi]
					if k.isNull {
						cols[i].Cells[outRow] = query.NullCell()
						continue
					}
					switch r.plan.groupKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(k.i64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(k.f64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(k.bol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[k.tOff : k.tOff+k.tLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
					continue
				}
				acc := &r.groupAggs[base+i]
				if ao.agg == sqlast.AggCount {
					cols[i].Cells[outRow] = query.Int64Cell(acc.count)
					continue
				}
				if !acc.hasVal {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				switch ao.agg {
				case sqlast.AggSum:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						cols[i].Cells[outRow] = query.Int64Cell(acc.sumI64)
					} else {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64)
					}
				case sqlast.AggAvg:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(acc.sumI64) / float64(acc.count))
					} else {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64 / float64(acc.count))
					}
				case sqlast.AggMin:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(acc.minI64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.minF64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(acc.minBol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[acc.minOff : acc.minOff+acc.minLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
				case sqlast.AggMax:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(acc.maxI64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.maxF64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(acc.maxBol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[acc.maxOff : acc.maxOff+acc.maxLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
				}
			}
		}
		return query.NewResultCursor(&fr.res)
	}

	if r.isPoint {
		if len(r.cachedCells) == numCols {
			row := r.cur
			for i := range numCols {
				cols[i].Cells[0] = r.cachedCells[i][row]
			}
			return query.NewResultCursor(&fr.res)
		}
		for i := range numCols {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				cols[i].Cells[0] = query.NullCell()
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				cols[i].Cells[0] = query.Int64Cell(r.pointInt[i])
			case durable.TypedColFloat64:
				cols[i].Cells[0] = fr.appendFloat64Cell(r.pointFlt[i])
			case durable.TypedColBool:
				cols[i].Cells[0] = query.BoolCell(r.pointBol[i])
			case durable.TypedColText:
				cell, err := fr.appendTextCell(r.pointTxt[i])
				if err != nil {
					return query.Cursor{}, err
				}
				cols[i].Cells[0] = cell
			default:
				cols[i].Cells[0] = query.NullCell()
			}
		}
		return query.NewResultCursor(&fr.res)
	}

	if len(r.cachedCells) == numCols && !r.reverseSeq && !r.useRowList && !r.lateMat {
		lo, hi := r.cur, r.end
		for i := range numCols {
			copy(cols[i].Cells, r.cachedCells[i][lo:hi])
		}
		return query.NewResultCursor(&fr.res)
	}

	for i := range numCols {
		dst := cols[i].Cells
		var cb *vrs1ColBuf
		if i < len(r.cachedCols) {
			cb = &r.cachedCols[i]
		} else if i < len(r.cols) {
			cb = &r.cols[i]
		} else {
			for outRow := range numRows {
				dst[outRow] = query.NullCell()
			}
			continue
		}
		if r.lateMat && r.lateMask[i] {
			nuls := r.lateNuls[i]
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				ints := r.lateInts[i]
				for outRow := range numRows {
					pos := r.cur + outRow
					if r.reverseSeq {
						pos = r.end - 1 - outRow
					}
					if nuls[pos] {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[pos])
					}
				}
			case durable.TypedColText:
				txts := r.lateTxts[i]
				for outRow := range numRows {
					pos := r.cur + outRow
					if r.reverseSeq {
						pos = r.end - 1 - outRow
					}
					if nuls[pos] {
						dst[outRow] = query.NullCell()
						continue
					}
					cell, err := fr.appendTextCell(txts[pos])
					if err != nil {
						return query.Cursor{}, err
					}
					dst[outRow] = cell
				}
			default:
				for outRow := range numRows {
					dst[outRow] = query.NullCell()
				}
			}
			continue
		}
		nulls := cb.nulls
		hasNulls := len(nulls) != 0
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			ints := cb.ints
			if !r.reverseSeq && !r.useRowList && !hasNulls {
				base := r.cur
				for outRow := range numRows {
					dst[outRow] = query.Int64Cell(ints[base+outRow])
				}
			} else if !r.reverseSeq && !r.useRowList {
				base := r.cur
				for outRow := range numRows {
					row := base + outRow
					if (nulls[row>>3] & (1 << (uint(row) & 7))) != 0 {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[row])
					}
				}
			} else {
				for outRow := range numRows {
					var row int
					if r.reverseSeq {
						row = r.end - 1 - outRow
					} else {
						pos := r.cur + outRow
						row = pos
						if r.useRowList {
							row = r.rowList[pos]
						}
					}
					if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[row])
					}
				}
			}
		case durable.TypedColFloat64:
			floats := cb.floats
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = fr.appendFloat64Cell(floats[row])
				}
			}
		case durable.TypedColBool:
			bools := cb.bools
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = query.BoolCell(bools[row])
				}
			}
		case durable.TypedColText:
			spans := cb.tSpans
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
					continue
				}
				cell, err := fr.appendTextCell(spans[row])
				if err != nil {
					return query.Cursor{}, err
				}
				dst[outRow] = cell
			}
		default:
			for outRow := range numRows {
				dst[outRow] = query.NullCell()
			}
		}
	}
	return query.NewResultCursor(&fr.res)
}

func (r *vrs1Rows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1Rows) Close() error {
	if r.closed {
		return nil
	}
	r.releaseToPool()
	return nil
}

func (r *vrs1Rows) Next(dest []sqldriver.Value) error {
	if r.closed || r.cur >= r.end {
		return io.EOF
	}
	var pos, row int
	if r.reverseSeq {
		r.end--
		pos = r.end
		row = r.end
	} else {
		pos = r.cur
		r.cur++
		row = pos
		if r.useRowList {
			row = r.rowList[pos]
		}
	}
	if r.plan.shape == vrs1ShapeCountAll {
		if len(dest) > 0 {
			dest[0] = r.countVal
		}
		return nil
	}
	if r.isAgg {
		gi := r.groupOrder[pos]
		base := gi * r.numAggOutputs
		var tsCols []sqlast.TimestampTypeKind
		if r.stmt != nil {
			tsCols = r.stmt.timestampCols
		}
		for i := range dest {
			if i >= r.numAggOutputs {
				dest[i] = nil
				continue
			}
			ao := r.plan.aggOutputs[i]
			if ao.agg == sqlast.AggNone {
				k := &r.groupKeys[gi]
				if k.isNull {
					dest[i] = nil
					continue
				}
				switch r.plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = k.i64
				case durable.TypedColFloat64:
					dest[i] = k.f64
				case durable.TypedColBool:
					dest[i] = k.bol
				case durable.TypedColText:
					raw := r.groupTextArena[k.tOff : k.tOff+k.tLen]
					if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
						if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
							dest[i] = parsed
							continue
						}
					}
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
				continue
			}
			acc := &r.groupAggs[base+i]
			if ao.agg == sqlast.AggCount {
				dest[i] = acc.count
				continue
			}
			if !acc.hasVal {
				dest[i] = nil
				continue
			}
			switch ao.agg {
			case sqlast.AggSum:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					dest[i] = acc.sumI64
				} else {
					dest[i] = acc.sumF64
				}
			case sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					dest[i] = float64(acc.sumI64) / float64(acc.count)
				} else {
					dest[i] = acc.sumF64 / float64(acc.count)
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = acc.minI64
				case durable.TypedColFloat64:
					dest[i] = acc.minF64
				case durable.TypedColBool:
					dest[i] = acc.minBol
				case durable.TypedColText:
					raw := r.groupTextArena[acc.minOff : acc.minOff+acc.minLen]
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = acc.maxI64
				case durable.TypedColFloat64:
					dest[i] = acc.maxF64
				case durable.TypedColBool:
					dest[i] = acc.maxBol
				case durable.TypedColText:
					raw := r.groupTextArena[acc.maxOff : acc.maxOff+acc.maxLen]
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
			}
		}
		return nil
	}

	var tsCols []sqlast.TimestampTypeKind
	if r.stmt != nil {
		tsCols = r.stmt.timestampCols
	}
	if r.isPoint {
		for i := range dest {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				dest[i] = nil
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = r.pointInt[i]
			case durable.TypedColFloat64:
				dest[i] = r.pointFlt[i]
			case durable.TypedColBool:
				dest[i] = r.pointBol[i]
			case durable.TypedColText:
				raw := r.pointTxt[i]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			default:
				dest[i] = nil
			}
		}
		return nil
	}

	for i := range dest {
		var cb *vrs1ColBuf
		if i < len(r.cachedCols) {
			cb = &r.cachedCols[i]
		} else if i < len(r.cols) {
			cb = &r.cols[i]
		} else {
			dest[i] = nil
			continue
		}
		if r.lateMat && r.lateMask[i] {
			if r.lateNuls[i][pos] {
				dest[i] = nil
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = r.lateInts[i][pos]
			case durable.TypedColText:
				raw := r.lateTxts[i][pos]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			}
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dest[i] = nil
			continue
		}
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			dest[i] = cb.ints[row]
		case durable.TypedColFloat64:
			dest[i] = cb.floats[row]
		case durable.TypedColBool:
			dest[i] = cb.bools[row]
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
				if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
					dest[i] = parsed
					continue
				}
			}
			if len(raw) == 0 {
				dest[i] = []byte{}
			} else {
				dest[i] = raw
			}
		default:
			dest[i] = nil
		}
	}
	return nil
}
