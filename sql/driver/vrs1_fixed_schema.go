package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"math"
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
		t = c.db.tables.get(tableName)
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
			t = c.db.tables.get(tableName)
			if t == nil || t.collection == nil || t.meta != meta {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
			c.db.mu.RUnlock()
			_ = curEpoch
		}
		compiledSchema, compiledPK, colNames, ok := meta.compileVRS1Schema()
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
	jitOutIdx []uint32
	jitNodes  [exprjit.MaxOps]exprjit.Node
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
