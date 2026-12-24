package query

import (
	"cmp"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store/durable"
)

// integerGroupsPlan is the small proof the direct integer GROUP BY path needs
// after compilation: one outer integer GROUP BY path, optional ORDER BY on that
// path, and repeated COUNT(*) or non-float SUM of one shared outer path.
type integerGroupsPlan struct {
	group  compiledPath
	sum    compiledPath
	hasSum bool
}

func (p *plan) integerGroupsPlan() (integerGroupsPlan, bool) {
	if p == nil || p.where != nil || !p.grouped || len(p.groupCols) != 1 ||
		len(p.joins) != 0 || len(p.marks) != 0 || p.runtimeSQLPaths ||
		p.requiresSQLDomainScan() {
		return integerGroupsPlan{}, false
	}
	groupIndex := p.groupCols[0]
	if groupIndex < 0 || groupIndex >= len(p.valuePaths) {
		return integerGroupsPlan{}, false
	}
	group := p.valuePaths[groupIndex]
	if group.join != joinPathOuter || group.indexPath() == "" ||
		group.indexPath() == "/" {
		return integerGroupsPlan{}, false
	}
	for _, order := range p.order {
		if order.slot != 0 || order.value != groupIndex {
			return integerGroupsPlan{}, false
		}
	}
	result := integerGroupsPlan{group: group}
	hasAggregate := false
	for _, column := range p.columns {
		switch column.agg {
		case aggNone:
			if column.value != groupIndex || column.slot != 0 {
				return integerGroupsPlan{}, false
			}
		case aggCount:
			hasAggregate = true
			if column.value >= 0 {
				return integerGroupsPlan{}, false
			}
		case aggSum:
			hasAggregate = true
			if column.num < 0 || column.num >= len(p.numPaths) || column.argType.IsFloat() {
				return integerGroupsPlan{}, false
			}
			sum := p.numPaths[column.num]
			if sum.join != joinPathOuter || sum.indexPath() == "" ||
				sum.indexPath() == "/" {
				return integerGroupsPlan{}, false
			}
			if !result.hasSum {
				result.sum, result.hasSum = sum, true
			} else if result.sum.indexPath() != sum.indexPath() {
				return integerGroupsPlan{}, false
			}
		default:
			return integerGroupsPlan{}, false
		}
	}
	if !hasAggregate {
		return integerGroupsPlan{}, false
	}
	return result, true
}

func integerGroupHash(key int64) uint64 {
	x := uint64(key)
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	return x ^ (x >> 33)
}

type fastSumFilterKind uint8

const (
	fastSumFilterNone fastSumFilterKind = iota
	fastSumFilterInt
	fastSumFilterDictEq
	fastSumFilterDictPrefix
)

type fastColumnSumPlan struct {
	hasFilter  bool
	filterKind fastSumFilterKind
	filterCol  int // index in fileColumns.wanted
	filterOp   Op
	filterVal  int64
	filterStr  string // unescaped string literal (Eq) or strict trailing-'%' LIKE prefix
}

func (p *plan) fastColumnSum(c *fileColumns) (fastColumnSumPlan, bool) {
	if p == nil || p.grouped || !p.singleRow || len(p.joins) != 0 || len(p.marks) != 0 ||
		p.runtimeSQLPaths || p.requiresSQLDomainScan() || len(p.columns) == 0 {
		return fastColumnSumPlan{}, false
	}
	hasSum := false
	for _, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value >= 0 {
				return fastColumnSumPlan{}, false
			}
		case aggSum:
			if col.num < 0 || col.num >= len(c.nums) || col.argType.IsFloat() {
				return fastColumnSumPlan{}, false
			}
			hasSum = true
		default:
			return fastColumnSumPlan{}, false
		}
	}
	if !hasSum {
		return fastColumnSumPlan{}, false
	}
	out := fastColumnSumPlan{}
	if p.where != nil {
		w := p.where
		if len(w.kids) != 0 || w.col < 0 || w.col >= len(c.values) {
			return fastColumnSumPlan{}, false
		}
		switch w.kind {
		case predCmp:
			if w.lit.kind == kindNumber && w.lit.isInt {
				switch w.op {
				case Eq, Ne, Lt, Le, Gt, Ge:
				default:
					return fastColumnSumPlan{}, false
				}
				out.hasFilter = true
				out.filterKind = fastSumFilterInt
				out.filterCol = c.values[w.col]
				out.filterOp = w.op
				out.filterVal = w.lit.ival
			} else if w.lit.kind == kindString && w.op == Eq && isSimpleUnescapedString(w.lit.sval) {
				out.hasFilter = true
				out.filterKind = fastSumFilterDictEq
				out.filterCol = c.values[w.col]
				out.filterOp = Eq
				out.filterStr = w.lit.sval
			} else {
				return fastColumnSumPlan{}, false
			}
		case predLike:
			if w.insensitive {
				return fastColumnSumPlan{}, false
			}
			prefix, ok := parseStrictLikePrefix(w.pattern)
			if !ok || !isSimpleUnescapedString(prefix) {
				return fastColumnSumPlan{}, false
			}
			out.hasFilter = true
			out.filterKind = fastSumFilterDictPrefix
			out.filterCol = c.values[w.col]
			out.filterStr = prefix
		default:
			return fastColumnSumPlan{}, false
		}
	}
	return out, true
}

func fastColumnSumMatches(op Op, v, target int64) bool {
	switch op {
	case Eq:
		return v == target
	case Ne:
		return v != target
	case Lt:
		return v < target
	case Le:
		return v <= target
	case Gt:
		return v > target
	case Ge:
		return v >= target
	default:
		return false
	}
}

// tryReduceFastSum reduces a single-row COUNT(*)/SUM(int) batch directly from
// ColumnBlockInts without spreading ints, boxing scalars, or building a
// selection vector. It returns false (preserving prior part.accs) whenever any
// block requires the general evaluator or overflows int64.
func (p *plan) tryReduceFastSum(
	planCols *fileColumns,
	fs fastColumnSumPlan,
	rows int,
	blocks []storeio.ColumnBlock,
	part *filePartial,
	slot *fileSlot,
	budget *aggregateBudget,
) (bool, error) {
	if !fs.hasFilter {
		if len(p.columns) > 8 {
			return false, nil
		}
		var sums [8]int64
		var counts [8]int64
		for i, col := range p.columns {
			if col.agg != aggSum {
				continue
			}
			b := &blocks[planCols.nums[col.num]]
			if b.Count == 0 {
				continue
			}
			if b.Kind != storeio.ColumnBlockInts {
				return false, nil
			}
			vals := b.Ints[:b.Count]
			var colSum, colCount int64
			for lo := 0; lo < len(vals); lo += columnbatch.MaxBatchRows {
				hi := min(lo+columnbatch.MaxBatchRows, len(vals))
				cb := columnbatch.Column{
					Type: columnbatch.TypeInt64,
					Rows: hi - lo,
					I64:  vals[lo:hi],
				}
				chunkSum, chunkCount, overflow := columnbatch.SumInt64(&cb, nil)
				if overflow {
					rleRes := EvalLocalRLEAggFromInts(vals, nil)
					if rleRes.Overflow {
						return false, nil
					}
					colSum = rleRes.Sum
					colCount = rleRes.Count
					break
				}
				next := colSum + chunkSum
				if ((colSum ^ next) & (chunkSum ^ next)) < 0 {
					rleRes := EvalLocalRLEAggFromInts(vals, nil)
					if rleRes.Overflow {
						return false, nil
					}
					colSum = rleRes.Sum
					colCount = rleRes.Count
					break
				}
				colSum = next
				colCount += chunkCount
			}
			sums[i] = colSum
			counts[i] = colCount
		}
		accs := part.accs
		if accs == nil {
			accs = resize(slot.accs, len(p.columns))
			resetAggs(accs)
		}
		for i, col := range p.columns {
			switch col.agg {
			case aggCount:
				accs[i].count += rows
			case aggSum:
				if counts[i] > 0 {
					if err := accs[i].addInt64Chunk(sums[i], int(counts[i]), budget); err != nil {
						return true, err
					}
				}
			}
		}
		slot.accs, part.accs = accs, accs
		part.bytes = int64(len(accs)) * aggAccStructBytes
		return true, nil
	}

	if fs.filterKind == fastSumFilterDictEq || fs.filterKind == fastSumFilterDictPrefix {
		return p.tryReduceDictFilterSum(planCols, fs, rows, blocks, part, slot, budget)
	}

	fb := &blocks[fs.filterCol]
	if fb.Kind != storeio.ColumnBlockInts || fb.Count != rows {
		return false, nil
	}
	for _, col := range p.columns {
		if col.agg == aggSum {
			b := &blocks[planCols.nums[col.num]]
			if b.Count != 0 && (b.Kind != storeio.ColumnBlockInts || b.Count != rows) {
				return false, nil
			}
		}
	}
	accs := part.accs
	if accs == nil {
		accs = resize(slot.accs, len(p.columns))
		resetAggs(accs)
	}
	fvals := fb.Ints[:rows]
	target := fs.filterVal
	op := fs.filterOp
	// Check if single SUM column (common case) to run one tight loop.
	sumIdx := -1
	multiSum := false
	for i, col := range p.columns {
		if col.agg == aggSum {
			if sumIdx < 0 {
				sumIdx = i
			} else {
				multiSum = true
				break
			}
		}
	}
	if !multiSum && sumIdx >= 0 {
		vb := &blocks[planCols.nums[p.columns[sumIdx].num]]
		var count int64
		var sum int64
		if vb.Count == 0 {
			for _, fv := range fvals {
				if fastColumnSumMatches(op, fv, target) {
					count++
				}
			}
		} else {
			vvals := vb.Ints[:rows]
			for r, fv := range fvals {
				if !fastColumnSumMatches(op, fv, target) {
					continue
				}
				v := vvals[r]
				s := sum + v
				if ((sum ^ s) & (v ^ s)) < 0 {
					return false, nil
				}
				sum = s
				count++
			}
		}
		for i, col := range p.columns {
			switch col.agg {
			case aggCount:
				accs[i].count += int(count)
			case aggSum:
				if vb.Count != 0 && count > 0 {
					if err := accs[i].addInt64Chunk(sum, int(count), budget); err != nil {
						return true, err
					}
				}
			}
		}
		slot.accs, part.accs = accs, accs
		part.bytes = int64(len(accs)) * aggAccStructBytes
		return true, nil
	}

	return false, nil
}

// tryReduceDictFilterSum reduces a single-row COUNT(*)/SUM(int) batch filtered
// by a string equality or strict prefix LIKE directly over ColumnBlockDict
// without decoding strings per row or mutating part/slot on fallback.
func (p *plan) tryReduceDictFilterSum(
	planCols *fileColumns,
	fs fastColumnSumPlan,
	rows int,
	blocks []storeio.ColumnBlock,
	part *filePartial,
	slot *fileSlot,
	budget *aggregateBudget,
) (bool, error) {
	if len(p.columns) > 8 {
		return false, nil
	}
	fb := &blocks[fs.filterCol]
	var valBlocks [8]*storeio.ColumnBlock
	var colToSum [8]int
	var sums [8]int64
	numSums := 0
	for i, col := range p.columns {
		if col.agg == aggSum {
			valBlocks[numSums] = &blocks[planCols.nums[col.num]]
			colToSum[i] = numSums
			numSums++
		} else {
			colToSum[i] = -1
		}
	}
	isPrefix := fs.filterKind == fastSumFilterDictPrefix
	count, ok := EvalLocalColumnBlockDictFilterSum(fb, rows, fs.filterStr, isPrefix, valBlocks[:numSums], sums[:numSums])
	if !ok {
		return false, nil
	}
	accs := part.accs
	if accs == nil {
		accs = resize(slot.accs, len(p.columns))
		resetAggs(accs)
	}
	for i, col := range p.columns {
		switch col.agg {
		case aggCount:
			accs[i].count += int(count)
		case aggSum:
			si := colToSum[i]
			if valBlocks[si].Count != 0 && count > 0 {
				if err := accs[i].addInt64Chunk(sums[si], int(count), budget); err != nil {
					return true, err
				}
			}
		}
	}
	slot.accs, part.accs = accs, accs
	part.bytes = int64(len(accs)) * aggAccStructBytes
	return true, nil
}

type fastIntGroupSlot struct {
	key   int64
	group int32
	gen   uint32
}

type fastIntGroupEntry struct {
	key   int64
	count int
	sum   int64
	first uint64
}

// fastIntGroupTable is a small, zero-alloc open-addressed table for single
// integer-key GROUP BY queries over ColumnBlockInts. It resets in O(1) via a
// generation counter and avoids scalar boxing, key byte encoding, and arenas.
type fastIntGroupTable struct {
	slots  []fastIntGroupSlot
	groups []fastIntGroupEntry
	gen    uint32
	sink   tableaccess.Sink

	// Active scan state.
	keyCol      int
	valCol      int
	hasSum      bool
	memoryLimit int64
	rows        uint64
	batches     uint64
	peakRows    int
	declined    bool
	lease       aggregateLease

	// High-cardinality HyperExecAgg path (active when snapshot.Len() > hyperDefaultRadixThreshold).
	hyperMode         bool
	hyperArena        HyperAggArena
	hyperKeys         []int64
	hyperVals         []int64
	hyperZeroLen      int
	hyperPosSat       uint64
	hyperNegSat       uint64
	hyperOverflowRisk bool
}

func (g *fastIntGroupTable) release() {
	g.slots = nil
	g.groups = nil
	g.gen = 0
	g.hyperKeys = nil
	g.hyperVals = nil
	g.hyperZeroLen = 0
	g.hyperMode = false
}

func (g *fastIntGroupTable) reset() {
	g.gen++
	if g.gen == 0 {
		clear(g.slots)
		g.gen = 1
	}
	if len(g.slots) == 0 {
		g.slots = make([]fastIntGroupSlot, 64)
		g.gen = 1
	}
	g.groups = g.groups[:0]
	g.rows, g.batches, g.peakRows, g.declined = 0, 0, 0, false
	g.hyperMode = false
	g.hyperKeys = g.hyperKeys[:0]
	g.hyperVals = g.hyperVals[:0]
	g.hyperPosSat, g.hyperNegSat, g.hyperOverflowRisk = 0, 0, false
}

func (g *fastIntGroupTable) grow() bool {
	newCap := len(g.slots) * 2
	if newCap < 64 {
		newCap = 64
	}
	need := int64(newCap)*16 + int64(cap(g.groups))*32
	if g.memoryLimit > 0 && need > g.memoryLimit {
		return false
	}
	g.slots = make([]fastIntGroupSlot, newCap)
	g.gen++
	if g.gen == 0 {
		g.gen = 1
	}
	mask := uint64(newCap - 1)
	gen := g.gen
	for id := range g.groups {
		key := g.groups[id].key
		at := int(integerGroupHash(key) & mask)
		for g.slots[at].gen == gen {
			at = (at + 1) & int(mask)
		}
		g.slots[at] = fastIntGroupSlot{key: key, group: int32(id), gen: gen}
	}
	return true
}

func (g *fastIntGroupTable) residentBytes() int64 {
	if g.hyperMode {
		return int64(cap(g.hyperKeys))*8 + int64(cap(g.hyperVals))*8 + int64(cap(g.groups))*32
	}
	return int64(cap(g.slots))*16 + int64(cap(g.groups))*32
}

func (g *fastIntGroupTable) consumeHyper(keys, vals []int64) bool {
	if g.memoryLimit > 0 {
		need := int64(len(g.hyperKeys)+len(keys)) * 16
		if need > g.memoryLimit {
			return false
		}
	}
	g.hyperKeys = append(g.hyperKeys, keys...)
	if vals != nil {
		// Track saturating positive and negative magnitudes separately.
		// If posSat <= MaxInt64 && negSat <= MaxInt64, no subset sum can ever overflow int64.
		posSat := g.hyperPosSat
		negSat := g.hyperNegSat
		for _, v := range vals {
			if v >= 0 {
				uv := uint64(v)
				if posSat > uint64(math.MaxInt64)-uv {
					posSat = math.MaxUint64
					g.hyperOverflowRisk = true
					break
				}
				posSat += uv
			} else {
				uv := uint64(-v)
				if uv > uint64(math.MaxInt64) || negSat > uint64(math.MaxInt64)-uv {
					negSat = math.MaxUint64
					g.hyperOverflowRisk = true
					break
				}
				negSat += uv
			}
		}
		g.hyperPosSat = posSat
		g.hyperNegSat = negSat
		if g.hyperOverflowRisk {
			return false
		}
		g.hyperZeroLen = 0
		g.hyperVals = append(g.hyperVals, vals...)
	}
	return true
}

func (g *fastIntGroupTable) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		g.declined = true
		return tableaccess.ErrStop
	}
	n := b.Len()
	if n == 0 {
		return nil
	}
	kb := &blocks[g.keyCol]
	if kb.Kind != storeio.ColumnBlockInts || kb.Count != n {
		g.declined = true
		return tableaccess.ErrStop
	}
	keys := kb.Ints[:n]
	var vals []int64
	if g.hasSum {
		vb := &blocks[g.valCol]
		if vb.Kind != storeio.ColumnBlockInts || vb.Count != n {
			g.declined = true
			return tableaccess.ErrStop
		}
		vals = vb.Ints[:n]
	}

	if g.hyperMode {
		if !g.consumeHyper(keys, vals) {
			g.declined = true
			return tableaccess.ErrStop
		}
		g.rows += uint64(n)
		g.batches++
		if n > g.peakRows {
			g.peakRows = n
		}
		return nil
	}
	return g.consumeKeysVals(keys, vals)
}

func (g *fastIntGroupTable) consumeKeysVals(keys, vals []int64) error {
	n := len(keys)
	if n == 0 {
		return nil
	}
	if g.hyperMode {
		if !g.consumeHyper(keys, vals) {
			g.declined = true
			return tableaccess.ErrStop
		}
		g.rows += uint64(n)
		g.batches++
		if n > g.peakRows {
			g.peakRows = n
		}
		return nil
	}

	slots := g.slots
	mask := uint64(len(slots) - 1)
	groups := g.groups
	gen := g.gen
	base := g.rows
	for i, key := range keys {
		if len(groups)*10+10 > len(slots)*7 {
			g.groups = groups
			if !g.grow() {
				g.declined = true
				return tableaccess.ErrStop
			}
			slots = g.slots
			mask = uint64(len(slots) - 1)
			groups = g.groups
			gen = g.gen
		}
		at := int(integerGroupHash(key) & mask)
		for {
			s := &slots[at]
			if s.gen != gen {
				id := int32(len(groups))
				groups = append(groups, fastIntGroupEntry{key: key, first: base + uint64(i)})
				s.key, s.group, s.gen = key, id, gen
			}
			if s.key == key {
				entry := &groups[s.group]
				entry.count++
				if vals != nil {
					v := vals[i]
					sum := entry.sum + v
					if ((entry.sum ^ sum) & (v ^ sum)) < 0 {
						g.groups = groups
						g.declined = true
						return tableaccess.ErrStop
					}
					entry.sum = sum
				}
				break
			}
			at = (at + 1) & int(mask)
		}
	}
	g.groups = groups
	g.rows += uint64(n)
	g.batches++
	if n > g.peakRows {
		g.peakRows = n
	}
	return nil
}

func compareFastIntGroupAsc(a, b fastIntGroupEntry) int  { return cmp.Compare(a.key, b.key) }
func compareFastIntGroupDesc(a, b fastIntGroupEntry) int { return cmp.Compare(b.key, a.key) }

// tryRunFastIntGroups executes a single-integer-key GROUP BY directly over
// ColumnBlockInts on the calling goroutine without arenas, scalar boxing, or
// byte-encoded keys. Returns handled=false if any block declines or overflows.
func (p *plan) tryRunFastIntGroups(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	shape, ok := p.integerGroupsPlan()
	if !ok || snapshot.Len() <= hyperDefaultRadixThreshold {
		if res, fastStats, handled, fastErr := p.tryRunLateMatGroupBy(e, snapshot, skipFilter, n, stats, ok); handled {
			return res, fastStats, true, fastErr
		}
	}
	if !ok || (p.hasLimit && p.limit == 0) {
		return Result{}, ExecStats{}, false, nil
	}
	if n.memoryBytes > 0 && n.memoryBytes < 64*16+32 {
		return Result{}, ExecStats{}, false, nil
	}
	groupColIdx := p.groupCols[0]
	if groupColIdx < 0 || groupColIdx >= len(colPlan.values) {
		return Result{}, ExecStats{}, false, nil
	}
	keyCol := colPlan.values[groupColIdx]
	valCol := -1
	if shape.hasSum {
		sumNumIdx := -1
		for _, c := range p.columns {
			if c.agg == aggSum {
				sumNumIdx = c.num
				break
			}
		}
		if sumNumIdx < 0 || sumNumIdx >= len(colPlan.nums) {
			return Result{}, ExecStats{}, false, nil
		}
		valCol = colPlan.nums[sumNumIdx]
	}

	g := &e.file.fastGroups
	if g.sink == nil {
		g.sink = g.consume
	}
	g.reset()
	g.keyCol, g.valCol, g.hasSum, g.memoryLimit = keyCol, valCol, shape.hasSum, n.memoryBytes
	snapRows := snapshot.Len()
	if snapRows > hyperDefaultRadixThreshold {
		need := int64(snapRows) * 16
		if n.memoryBytes <= 0 || need <= n.memoryBytes {
			g.hyperMode = true
			if cap(g.hyperKeys) < int(snapRows) {
				g.hyperKeys = make([]int64, 0, snapRows)
			}
			if cap(g.hyperVals) < int(snapRows) {
				g.hyperVals = make([]int64, 0, snapRows)
				g.hyperZeroLen = 0
			}
		}
	}

	var vrtScratch durable.VRT1PlaneStreamScratch
	var vrtDone bool
	if vrt := snapshot.TypedTupleSchema(); vrt != nil && skipFilter == nil &&
		groupColIdx < len(p.valuePaths) && p.valuePaths[groupColIdx].topLevel {
		keyIdx := vrt.ColumnIndex(p.valuePaths[groupColIdx].name)
		valIdx := -1
		if shape.hasSum {
			for _, c := range p.columns {
				if c.agg == aggSum && c.num >= 0 && c.num < len(p.numPaths) && p.numPaths[c.num].topLevel {
					valIdx = vrt.ColumnIndex(p.numPaths[c.num].name)
					break
				}
			}
		}
		if keyIdx >= 0 && (!shape.hasSum || valIdx >= 0) {
			var idxBuf [2]int
			colIdxs := idxBuf[:1]
			colIdxs[0] = keyIdx
			if shape.hasSum {
				colIdxs = idxBuf[:2]
				colIdxs[1] = valIdx
			}
			_, handled, verr := snapshot.VisitVRT1FixedInt64Columns(
				vrt, colIdxs, &vrtScratch,
				func(rows int, cols [][]int64, nulls [][]bool) error {
					if err := e.Workspace.checkCanceled(); err != nil {
						return err
					}
					for r := range rows {
						if nulls[0][r] || (shape.hasSum && nulls[1][r]) {
							g.declined = true
							return tableaccess.ErrStop
						}
					}
					var vals []int64
					if shape.hasSum {
						vals = cols[1][:rows]
					}
					return g.consumeKeysVals(cols[0][:rows], vals)
				},
			)
			if verr != nil && !errors.Is(verr, tableaccess.ErrStop) {
				return Result{}, ExecStats{}, true, verr
			}
			if handled && !g.declined && g.rows == snapRows {
				vrtDone = true
			} else {
				g.reset()
				g.keyCol, g.valCol, g.hasSum, g.memoryLimit = keyCol, valCol, shape.hasSum, n.memoryBytes
				g.hyperMode = snapRows > hyperDefaultRadixThreshold && (n.memoryBytes <= 0 || int64(snapRows)*16 <= n.memoryBytes)
			}
		}
	}
	if !vrtDone {
		if len(e.file.spans) < 1 {
			e.file.spans = resize(e.file.spans, 1)
		}
		r := e.file.spans[0]
		if r == nil {
			r = &fileSpanReader{reader: tableaccess.NewDurableReader(nil), resume: make(chan bool, 1)}
			r.sink = r.reduce
			e.file.spans[0] = r
		}
		r.cancel.flag = e.Options.Cancel
		r.reader.Reset(snapshot)
		r.reader.Narrow.Skip = skipFilter
		r.reader.MaxBytes = int(n.batchBytes)
		err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, g.sink)
		r.reader.Reset(nil)
		r.reader.Narrow.Skip = nil
		r.cancel.flag = nil
		if err != nil {
			return Result{}, ExecStats{}, true, err
		}
		if g.declined || g.rows != snapRows {
			g.release()
			return Result{}, ExecStats{}, false, nil
		}
	}
	if g.hyperMode {
		kSlice := g.hyperKeys
		vSlice := g.hyperVals
		if !g.hasSum {
			vSlice = vSlice[:len(kSlice)]
			if g.hyperZeroLen < len(kSlice) {
				clear(vSlice[g.hyperZeroLen:])
				g.hyperZeroLen = len(kSlice)
			}
		}
		hWorkers := n.workers
		if e.Options.Workers == 1 {
			hWorkers = 1
		}
		hGroups, herr := HyperExecAgg(&g.hyperArena, kSlice, vSlice, HyperConfig{Workers: hWorkers})
		if herr != nil {
			g.release()
			return Result{}, ExecStats{}, false, nil
		}
		if cap(g.groups) < len(hGroups) {
			g.groups = make([]fastIntGroupEntry, len(hGroups))
		} else {
			g.groups = g.groups[:len(hGroups)]
		}
		for i := range hGroups {
			hg := hGroups[i]
			g.groups[i] = fastIntGroupEntry{key: hg.Key, count: int(hg.Count), sum: hg.Sum}
		}
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	groups := g.groups
	if len(p.order) > 0 {
		if p.order[0].dir == Desc {
			slices.SortFunc(groups, compareFastIntGroupDesc)
		} else {
			slices.SortFunc(groups, compareFastIntGroupAsc)
		}
	}
	outRows := len(groups)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	if shape.hasSum && outRows > 0 {
		if err := g.lease.reserve(&e.Workspace.aggregateBudget, int64(outRows)*aggregateAccBaseBytes); err != nil {
			return Result{}, ExecStats{}, true, err
		}
	}
	if err := prepareResult(&e.Result, p, outRows); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	for colIdx, col := range p.columns {
		cells := e.Result.Columns[colIdx].Cells
		switch col.agg {
		case aggNone:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(groups[row].key)}
			}
		case aggCount:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(groups[row].count)}
			}
		case aggSum:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(groups[row].sum)}
			}
		}
	}
	stats.Workers = 1
	stats.RowsScanned = g.rows
	stats.GroupedIntegerRows = g.rows
	stats.BufferedBytes = g.residentBytes()
	stats.Batches = g.batches
	stats.PeakBatchRows = g.peakRows
	return e.Result, stats, true, nil
}
