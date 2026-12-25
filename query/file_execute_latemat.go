package query

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

var disableLateMatForBench atomic.Bool

// lateMatScratchPair pools reusable query-compilation scratch for the
// compressed late-mat lane. The much larger DurableLateMatScratch and
// DurableGroupByScratch (~1.15 MiB) are pooled separately so ungrouped
// aggregates and declined plans never allocate the GROUP BY table.
type lateMatScratchPair struct {
	preds   [32]storeio.LeafPredicate
	orPreds [32]storeio.LeafPredicate
	specs   [32]storeio.LeafAggSpec
	accs    [32]storeio.LeafAggAcc
	inStrs  [32][]byte
	strBuf  [2048]byte
	strLen  int
	q       storeio.LeafQuery
}

// copyBytes appends s into sp's inline stack/pooled buffer with zero heap allocation.
func (sp *lateMatScratchPair) copyBytes(s string) ([]byte, bool) {
	if sp.strLen+len(s) > len(sp.strBuf) {
		return nil, false
	}
	start := sp.strLen
	sp.strLen += copy(sp.strBuf[start:], s)
	return sp.strBuf[start:sp.strLen], true
}

// maxLateMatFallbackBytes caps the reusable fallback buffer retained inside
// bounded scratchlease.Pool slots so oversized rows cannot pin large heap
// allocations across idle periods.
const maxLateMatFallbackBytes = 64 << 10

var (
	lateMatScratchPool        scratchlease.Pool[lateMatScratchPair]
	lateMatAggScratchPool     scratchlease.Pool[durable.DurableLateMatScratch]
	lateMatGroupByScratchPool scratchlease.Pool[durable.DurableGroupByScratch]
)

func acquireLateMatScratch() *lateMatScratchPair {
	if sp := lateMatScratchPool.Get(); sp != nil {
		return sp
	}
	return new(lateMatScratchPair)
}

func releaseLateMatScratch(sp *lateMatScratchPair) {
	if sp == nil {
		return
	}
	// Clear borrowed key/string slices before returning to pool so no plan/page
	// pointers are retained across executions.
	clear(sp.preds[:])
	clear(sp.orPreds[:])
	clear(sp.specs[:])
	clear(sp.inStrs[:])
	sp.strLen = 0
	sp.q = storeio.LeafQuery{}
	lateMatScratchPool.Put(sp)
}

func acquireLateMatAggScratch() *durable.DurableLateMatScratch {
	if agg := lateMatAggScratchPool.Get(); agg != nil {
		return agg
	}
	return new(durable.DurableLateMatScratch)
}

func releaseLateMatAggScratch(agg *durable.DurableLateMatScratch) {
	if agg == nil {
		return
	}
	_ = agg.Close()
	if cap(agg.Fallback) > maxLateMatFallbackBytes {
		return
	}
	lateMatAggScratchPool.Put(agg)
}

func acquireLateMatGroupByScratch() *durable.DurableGroupByScratch {
	if gb := lateMatGroupByScratchPool.Get(); gb != nil {
		return gb
	}
	return new(durable.DurableGroupByScratch)
}

func releaseLateMatGroupByScratch(gb *durable.DurableGroupByScratch) {
	if gb == nil {
		return
	}
	_ = gb.Close()
	if cap(gb.Fallback) > maxLateMatFallbackBytes {
		return
	}
	lateMatGroupByScratchPool.Put(gb)
}

// topLevelKey copies the raw JSON object member name for a single-segment
// unescaped RFC 6901 pointer (e.g. "/tenant" -> "tenant") into sp's inline buffer.
func topLevelKey(cp *compiledPath, sp *lateMatScratchPair) ([]byte, bool) {
	if cp == nil || cp.join != joinPathOuter {
		return nil, false
	}
	ptr := cp.indexPath()
	if len(ptr) < 2 || ptr[0] != '/' {
		return nil, false
	}
	key := ptr[1:]
	if strings.IndexByte(key, '/') >= 0 || strings.IndexByte(key, '~') >= 0 {
		return nil, false
	}
	return sp.copyBytes(key)
}

func isUnescapedJSONString(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c < 0x20 || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}

// compileLateMatWhere translates simple single-table WHERE predicates into
// storeio.LeafPredicate slices inside sp. It is strictly fail-closed and
// preserves exact SQL 3-valued NULL semantics (e.g. != adds IS NOT NULL;
// NOT (cmp) declines rather than matching NULL rows).
func compileLateMatWhere(p *plan, pred *compiledPredicate, sp *lateMatScratchPair) (nPreds, nOrPreds int, ok bool) {
	if pred == nil {
		return 0, 0, true
	}
	if pred.kind == predAnd {
		for _, kid := range pred.kids {
			if kid.kind == predOr {
				if nOrPreds > 0 {
					return 0, 0, false
				}
				for _, okid := range kid.kids {
					if !appendLateMatLeafPred(p, okid, sp.orPreds[:], &nOrPreds, sp) {
						return 0, 0, false
					}
				}
				continue
			}
			if !appendLateMatLeafPred(p, kid, sp.preds[:], &nPreds, sp) {
				return 0, 0, false
			}
		}
		return nPreds, nOrPreds, true
	}
	if pred.kind == predOr {
		for _, okid := range pred.kids {
			if !appendLateMatLeafPred(p, okid, sp.orPreds[:], &nOrPreds, sp) {
				return 0, 0, false
			}
		}
		return 0, nOrPreds, true
	}
	if !appendLateMatLeafPred(p, pred, sp.preds[:], &nPreds, sp) {
		return 0, 0, false
	}
	return nPreds, 0, true
}

func appendLateMatLeafPred(p *plan, pred *compiledPredicate, dst []storeio.LeafPredicate, n *int, sp *lateMatScratchPair) bool {
	if pred == nil {
		return false
	}
	push := func(lp storeio.LeafPredicate) bool {
		if *n >= len(dst) {
			return false
		}
		dst[*n] = lp
		*n++
		return true
	}
	switch pred.kind {
	case predIsNull:
		if pred.col < 0 || pred.col >= len(p.valuePaths) {
			return false
		}
		key, ok := topLevelKey(&p.valuePaths[pred.col], sp)
		if !ok {
			return false
		}
		return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNull})

	case predNot:
		if len(pred.kids) != 1 {
			return false
		}
		inner := pred.kids[0]
		// Only NOT (col IS NULL) is unconditionally safe under SQL 3-valued NULL logic.
		if inner.kind == predIsNull && inner.col >= 0 && inner.col < len(p.valuePaths) {
			key, ok := topLevelKey(&p.valuePaths[inner.col], sp)
			if !ok {
				return false
			}
			return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull})
		}
		return false

	case predCmp:
		if pred.col < 0 || pred.col >= len(p.valuePaths) {
			return false
		}
		key, ok := topLevelKey(&p.valuePaths[pred.col], sp)
		if !ok {
			return false
		}
		switch pred.lit.kind {
		case kindNumber:
			if !pred.lit.isInt {
				return false
			}
			v := pred.lit.ival
			if pred.op == Le && v == math.MaxInt64 || pred.op == Ge && v == math.MinInt64 {
				return false // the ends of the range stand for no bound
			}
			switch pred.op {
			case Eq:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqInt, IntLo: v})
			case Ne:
				// Exact SQL 3-valued !=: NULL/missing rows must NOT match!
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}) &&
					push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqInt, IntLo: v, Negate: true})
			case Lt:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredRangeInt, IntLo: math.MinInt64, IntHi: v, LoIncl: true, HiIncl: false})
			case Le:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredRangeInt, IntLo: math.MinInt64, IntHi: v, LoIncl: true, HiIncl: true})
			case Gt:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredRangeInt, IntLo: v, IntHi: math.MaxInt64, LoIncl: false, HiIncl: true})
			case Ge:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredRangeInt, IntLo: v, IntHi: math.MaxInt64, LoIncl: true, HiIncl: true})
			default:
				return false
			}
		case kindString:
			if !isUnescapedJSONString(pred.lit.sval) {
				return false
			}
			raw, ok := sp.copyBytes(pred.lit.sval)
			if !ok {
				return false
			}
			switch pred.op {
			case Eq:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: raw})
			case Ne:
				return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredIsNotNull}) &&
					push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: raw, Negate: true})
			default:
				return false
			}
		default:
			return false
		}

	case predLike:
		if pred.insensitive || pred.col < 0 || pred.col >= len(p.valuePaths) {
			return false
		}
		key, ok := topLevelKey(&p.valuePaths[pred.col], sp)
		if !ok {
			return false
		}
		pat := pred.pattern
		// Reject escapes or internal wildcards; admit pure 'prefix%' or exact 'literal'.
		if strings.IndexByte(pat, '\\') >= 0 || strings.IndexByte(pat, '_') >= 0 {
			return false
		}
		if idx := strings.IndexByte(pat, '%'); idx >= 0 {
			if idx != len(pat)-1 {
				return false
			}
			prefix := pat[:idx]
			if !isUnescapedJSONString(prefix) {
				return false
			}
			pb, ok := sp.copyBytes(prefix)
			if !ok {
				return false
			}
			return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredPrefixString, Str: pb})
		}
		if !isUnescapedJSONString(pat) {
			return false
		}
		pb, ok := sp.copyBytes(pat)
		if !ok {
			return false
		}
		return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredEqString, Str: pb})

	case predIn:
		if pred.col < 0 || pred.col >= len(p.valuePaths) || len(pred.lits) == 0 || len(pred.lits) > len(sp.inStrs) {
			return false
		}
		key, ok := topLevelKey(&p.valuePaths[pred.col], sp)
		if !ok {
			return false
		}
		// Only admit pure string IN-list with unescaped strings (zero allocs via sp.inStrs).
		for i := range pred.lits {
			if pred.lits[i].kind != kindString || !isUnescapedJSONString(pred.lits[i].sval) {
				return false
			}
			sb, ok := sp.copyBytes(pred.lits[i].sval)
			if !ok {
				return false
			}
			sp.inStrs[i] = sb
		}
		return push(storeio.LeafPredicate{Key: key, Op: storeio.LeafPredInStrings, Strs: sp.inStrs[:len(pred.lits)]})

	default:
		return false
	}
}

func compileLateMatAggColumns(p *plan, dst []storeio.LeafAggSpec, groupSlot int, sp *lateMatScratchPair) (n int, ok bool) {
	if p == nil || p.requiresSQLDomainScan() || len(p.joins) != 0 || len(p.marks) != 0 ||
		p.runtimeSQLPaths || len(p.groupPostOrder) != 0 || p.groupPostHasLimit || p.groupPostOffset > 0 {
		return 0, false
	}
	for _, col := range p.columns {
		switch col.agg {
		case aggNone:
			if groupSlot < 0 || col.slot != 0 || col.value != groupSlot {
				return 0, false
			}
			continue
		case aggCount:
			if n >= len(dst) {
				return 0, false
			}
			if col.value < 0 {
				dst[n] = storeio.LeafAggSpec{Op: storeio.LeafAggCountStar}
			} else {
				if col.value >= len(p.valuePaths) {
					return 0, false
				}
				key, ok := topLevelKey(&p.valuePaths[col.value], sp)
				if !ok {
					return 0, false
				}
				dst[n] = storeio.LeafAggSpec{Op: storeio.LeafAggCount, Key: key}
			}
			n++
		case aggSum:
			if n >= len(dst) || col.num < 0 || col.num >= len(p.numPaths) || col.argType.IsFloat() {
				return 0, false
			}
			key, ok := topLevelKey(&p.numPaths[col.num], sp)
			if !ok {
				return 0, false
			}
			dst[n] = storeio.LeafAggSpec{Op: storeio.LeafAggSumInt, Key: key}
			n++
		case aggMin:
			if n >= len(dst) || col.num < 0 || col.value >= 0 || col.num >= len(p.numPaths) || col.argType.IsFloat() {
				return 0, false
			}
			key, ok := topLevelKey(&p.numPaths[col.num], sp)
			if !ok {
				return 0, false
			}
			dst[n] = storeio.LeafAggSpec{Op: storeio.LeafAggMinInt, Key: key}
			n++
		case aggMax:
			if n >= len(dst) || col.num < 0 || col.value >= 0 || col.num >= len(p.numPaths) || col.argType.IsFloat() {
				return 0, false
			}
			key, ok := topLevelKey(&p.numPaths[col.num], sp)
			if !ok {
				return 0, false
			}
			dst[n] = storeio.LeafAggSpec{Op: storeio.LeafAggMaxInt, Key: key}
			n++
		default:
			return 0, false
		}
	}
	return n, n > 0
}

// tryRunLateMatAgg handles single-row ungrouped SQL aggregates directly through
// Snapshot.ExecuteLateMatAgg without unpacking columns or allocating rows.
// Returns false on any unsupported plan/predicate/type or dirty overlay so the
// caller falls back seamlessly to scanSpans.
func (p *plan) tryRunLateMatAgg(pool *filePool, m *fileMerge) bool {
	if disableLateMatForBench.Load() || p == nil || !p.singleRow || p.grouped ||
		p.where == nil || len(p.columns) > 32 {
		return false
	}
	sp := acquireLateMatScratch()
	defer releaseLateMatScratch(sp)

	nPreds, nOrPreds, ok := compileLateMatWhere(p, p.where, sp)
	if !ok {
		return false
	}
	nSpecs, ok := compileLateMatAggColumns(p, sp.specs[:], -1, sp)
	if !ok || nSpecs != len(p.columns) {
		return false
	}
	sp.q = storeio.LeafQuery{
		Preds:   sp.preds[:nPreds],
		OrPreds: sp.orPreds[:nOrPreds],
	}
	accs := sp.accs[:nSpecs]
	clear(accs)

	agg := acquireLateMatAggScratch()
	defer releaseLateMatAggScratch(agg)
	res, err := pool.job.snapshot.ExecuteLateMatAgg(&sp.q, sp.specs[:nSpecs], accs, agg)
	if err != nil || !res.Handled {
		return false
	}

	e := m.e
	if m.accs == nil {
		m.accs = resize(e.file.accs, len(p.columns))
		resetAggs(m.accs)
		e.file.accs = m.accs
	}
	for i, col := range p.columns {
		r := accs[i]
		dst := &m.accs[i]
		switch col.agg {
		case aggCount:
			dst.count = int(r.Count)
		case aggSum:
			if r.HasValue {
				dst.numN = 1
				dst.smallCoeff = r.IntVal
				dst.smallScale = 0
				dst.dscale = 0
			}
		case aggMin, aggMax:
			if r.HasValue {
				dst.flags = aggFlagInlineExtreme
				dst.numN = 1
				dst.smallCoeff = r.IntVal
				dst.smallScale = 0
			}
		}
	}
	m.e.Options.EngineStats.SetEngine(ExplainEngineLateMat)
	m.e.Options.EngineStats.AddZonemap(uint64(max(res.SkippedLeaves, 0)), uint64(max(res.Leaves-res.SkippedLeaves, 0)))
	m.scanned = uint64(pool.job.snapshot.Len())
	pool.scan.out = fileScanResult{batches: 1}
	return true
}

// tryRunLateMatGroupBy handles single-column SQL GROUP BY queries (string dict,
// NULL, or bounded integer keys, optional WHERE/ORDER BY/LIMIT) directly over
// compressed .vjc leaves via Snapshot.ExecuteLateMatGroupBy.
func (p *plan) tryRunLateMatGroupBy(
	e *Exec,
	snapshot *durable.Snapshot,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	stats ExecStats,
	fastIntOK bool,
) (Result, ExecStats, bool, error) {
	if disableLateMatForBench.Load() || p == nil || skipFilter != nil || !p.grouped || len(p.groupCols) != 1 ||
		(p.hasLimit && p.limit == 0) || len(p.columns) > storeio.MaxLateMatGroupAggs+1 {
		return Result{}, ExecStats{}, false, nil
	}
	if n.memoryBytes > 0 && n.memoryBytes < 64*16+32 {
		return Result{}, ExecStats{}, false, nil
	}
	groupColIdx := p.groupCols[0]
	if groupColIdx < 0 || groupColIdx >= len(p.valuePaths) {
		return Result{}, ExecStats{}, false, nil
	}
	sp := acquireLateMatScratch()
	defer releaseLateMatScratch(sp)

	grpKey, ok := topLevelKey(&p.valuePaths[groupColIdx], sp)
	if !ok {
		return Result{}, ExecStats{}, false, nil
	}
	for _, order := range p.order {
		if order.slot != 0 || order.value != groupColIdx {
			return Result{}, ExecStats{}, false, nil
		}
	}

	nPreds, nOrPreds, ok := compileLateMatWhere(p, p.where, sp)
	if !ok {
		return Result{}, ExecStats{}, false, nil
	}
	nSpecs, ok := compileLateMatAggColumns(p, sp.specs[:storeio.MaxLateMatGroupAggs], groupColIdx, sp)
	if !ok {
		return Result{}, ExecStats{}, false, nil
	}
	sp.q = storeio.LeafQuery{
		Preds:   sp.preds[:nPreds],
		OrPreds: sp.orPreds[:nOrPreds],
	}
	gb := acquireLateMatGroupByScratch()
	defer releaseLateMatGroupByScratch(gb)
	groups, res, err := snapshot.ExecuteLateMatGroupBy(&sp.q, storeio.LeafGroupKey{Key: grpKey}, sp.specs[:nSpecs], gb)
	if err != nil || !res.Handled {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	// Refuse mixed int/string non-null groups or escaped string keys BEFORE
	// touching e.Result so fallback stays completely clean.
	seenInt, seenStr, seenNull := false, false, false
	for i := range groups {
		g := &groups[i]
		if g.IsNull {
			seenNull = true
			continue
		}
		if g.IsIntKey {
			seenInt = true
		} else {
			if len(g.KeyRaw) < 2 || g.KeyRaw[0] != '"' || g.KeyRaw[len(g.KeyRaw)-1] != '"' ||
				bytes.IndexByte(g.KeyRaw[1:len(g.KeyRaw)-1], '\\') >= 0 {
				return Result{}, ExecStats{}, false, nil
			}
			seenStr = true
		}
	}
	// Let fastIntGroups own unfiltered pure-integer GROUP BY so its workspace
	// state and memory/budget fallback contracts stay 100% unchanged.
	if fastIntOK && seenInt && !seenStr && !seenNull {
		return Result{}, ExecStats{}, false, nil
	}
	if seenInt && seenStr && len(p.order) > 0 {
		return Result{}, ExecStats{}, false, nil
	}
	if n.memoryBytes > 0 && int64(len(groups))*64 > n.memoryBytes {
		return Result{}, ExecStats{}, false, nil
	}

	if len(p.order) > 0 && len(groups) > 1 {
		desc := p.order[0].dir == Desc
		slices.SortFunc(groups, func(a, b storeio.LeafGroupRow) int {
			var c int
			switch {
			case a.IsNull && b.IsNull:
				c = 0
			case a.IsNull:
				// PostgreSQL default: NULLS LAST on ASC, NULLS FIRST on DESC.
				if desc {
					return -1
				}
				return 1
			case b.IsNull:
				if desc {
					return 1
				}
				return -1
			case a.IsIntKey && b.IsIntKey:
				c = cmp.Compare(a.KeyInt, b.KeyInt)
			default:
				c = bytes.Compare(a.KeyRaw, b.KeyRaw)
			}
			if desc {
				return -c
			}
			return c
		})
	}

	outRows := len(groups)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	if outRows > 0 && nSpecs > 0 {
		var lease aggregateLease
		if err := lease.reserve(&e.Workspace.aggregateBudget, int64(outRows)*aggregateAccBaseBytes); err != nil {
			return Result{}, ExecStats{}, true, err
		}
	}
	if err := prepareResult(&e.Result, p, outRows); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	// Copy string group keys into Result-owned backing slice so borrowed
	// GroupByScratch memory can return safely to the pool.
	textNeed := 0
	for row := range outRows {
		g := &groups[row]
		if !g.IsNull && !g.IsIntKey && len(g.KeyRaw) >= 2 && g.KeyRaw[0] == '"' && g.KeyRaw[len(g.KeyRaw)-1] == '"' {
			textNeed += len(g.KeyRaw)
		}
	}
	if cap(e.Workspace.groupKey) < textNeed {
		e.Workspace.groupKey = make([]byte, 0, textNeed)
	}
	keyArena := e.Workspace.groupKey[:0]

	aggIdx := 0
	for colIdx, col := range p.columns {
		cells := e.Result.Columns[colIdx].Cells
		switch col.agg {
		case aggNone:
			for row := range outRows {
				g := &groups[row]
				switch {
				case g.IsNull:
					cells[row] = NullCell()
				case g.IsIntKey:
					cells[row] = Int64Cell(g.KeyInt)
				case len(g.KeyRaw) >= 2 && g.KeyRaw[0] == '"' && g.KeyRaw[len(g.KeyRaw)-1] == '"':
					start := len(keyArena)
					keyArena = append(keyArena, g.KeyRaw...)
					end := len(keyArena)
					cells[row] = QuotedStringCell(keyArena[start:end:end])
				default:
					return Result{}, ExecStats{}, false, nil
				}
			}
		case aggCount:
			for row := range outRows {
				cells[row] = Int64Cell(groups[row].Aggs[aggIdx].Count)
			}
			aggIdx++
		case aggSum, aggMin, aggMax:
			for row := range outRows {
				a := groups[row].Aggs[aggIdx]
				if !a.HasValue {
					cells[row] = NullCell()
				} else {
					cells[row] = Int64Cell(a.IntVal)
				}
			}
			aggIdx++
		}
	}
	if len(e.file.fastGroups.slots) != 0 {
		e.file.fastGroups.release()
	}
	e.Workspace.groupKey = keyArena
	e.Options.EngineStats.SetEngine(ExplainEngineLateMat)
	e.Options.EngineStats.AddZonemap(uint64(max(res.SkippedLeaves, 0)), uint64(max(res.Leaves-res.SkippedLeaves, 0)))
	stats.Workers = 1
	stats.RowsScanned = snapshot.Len()
	if seenInt && !seenStr {
		stats.GroupedIntegerRows = uint64(res.Matched)
	}
	stats.Batches = 1
	stats.PeakBatchRows = outRows
	_ = n
	return e.Result, stats, true, nil
}
