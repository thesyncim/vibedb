package driver

import (
	"math"
	"math/bits"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

type memoryProbeScratch struct {
	keys []int64
	occ  []uint64
}

func (ps *memoryProbeScratch) build(keys []int64) bool {
	if len(keys) == 0 {
		return false
	}
	want := len(keys) * 2
	capPow2 := 1
	for capPow2 < want {
		if capPow2 > 1<<20 {
			return false
		}
		capPow2 <<= 1
	}
	mask := uint64(capPow2 - 1)
	ps.keys = growSlice(ps.keys, capPow2)
	ps.occ = growSlice(ps.occ, (capPow2+63)>>6)
	clear(ps.occ)
	for _, k := range keys {
		slot := exprjit.HashMix64(uint64(k)) & mask
		for {
			w := slot >> 6
			bit := uint64(1) << (slot & 63)
			if (ps.occ[w] & bit) == 0 {
				ps.occ[w] |= bit
				ps.keys[slot] = k
				break
			}
			if ps.keys[slot] == k {
				break
			}
			slot = (slot + 1) & mask
		}
	}
	return true
}

type memoryF64Scratch struct {
	outF64     [memoryWireBinaryMaxCols][]float64
	f64Params  [exprjit.MaxParams]float64
	strViews   []exprjit.StringView16
	strArena   exprjit.StringArena
	strTgts    [exprjit.MaxStrViewCols][]byte
	probes     [exprjit.MaxProbeTables]memoryProbeScratch
	strProbes  [exprjit.MaxStrProbeTables]exprjit.StrProbeTable
	tmpKeys    []int64
	tmpStrs    []string
	colF64Mask uint32
}

var memoryF64ScratchPool = memlife.NewPool(
	func() *memoryF64Scratch { return &memoryF64Scratch{} },
	func(ms *memoryF64Scratch) bool {
		ms.colF64Mask = 0
		ms.strArena.Reset()
		ms.tmpKeys = ms.tmpKeys[:0]
		ms.tmpStrs = ms.tmpStrs[:0]
		return true
	},
)

const (
	strTgtExact uint8 = iota
	strTgtLikePrefix
	strTgtLowerExact
	strTgtLowerPrefix
)

type memoryStrTgtBind struct {
	argIdx   int // -1 for literal
	slot     uint8
	likeMode uint8
	lit      string
}

type memoryProbeBind struct {
	list []sqlast.Operand
	slot uint8
}

type memoryStrProbeBind struct {
	list []sqlast.Operand
	slot uint8
}

type memoryExprVal struct {
	node    int32
	isFloat bool
	isConst bool
	isNull  bool
	constI  int64
	constF  float64
	loI     int64
	hiI     int64
}

var exprCompareOpTable = [...]exprjit.Op{
	sqlast.OpEq: exprjit.OpEq, sqlast.OpNe: exprjit.OpNe,
	sqlast.OpLt: exprjit.OpLt, sqlast.OpLe: exprjit.OpLe,
	sqlast.OpGt: exprjit.OpGt, sqlast.OpGe: exprjit.OpGe,
}

func exprCompareOp(op sqlast.CmpOp) (exprjit.Op, bool) {
	if op < sqlast.OpEq || op > sqlast.OpGe {
		return 0, false
	}
	return exprCompareOpTable[op], true
}

func (d *memoryColumns) intColBounds(slot int, first int64, count int) (lo, hi int64, ok bool) {
	if !d.isIntCol(slot) {
		return 0, 0, false
	}
	if count == 0 {
		return 0, 0, true
	}
	f := &d.fields[slot]
	if slot == d.primary {
		if d.gap != 0 || first > math.MaxInt64-int64(count-1) {
			return 0, 0, false
		}
		return first, first + int64(count-1), true
	}
	if len(f.pages) == 0 {
		return 0, 0, false
	}
	var maxW uint8
	for i := range f.pages {
		maxW = max(maxW, f.pages[i].width)
	}
	lo, hi = math.MinInt64, math.MaxInt64
	if maxW > 0 && maxW <= 32 {
		half := int64(1) << (maxW - 1)
		lo, hi = -half, half-1
	}
	lo, hi = max(lo, f.lo), min(hi, f.hi)
	return lo, hi, lo <= hi
}

func (d *memoryColumns) firstCodeCol() int {
	for s := range d.fields {
		if d.isCodeCol(s) {
			return s
		}
	}
	return -1
}

type memoryExprBuilder struct {
	d            *memoryColumns
	e            *MemoryFastExecutor
	args         []any
	first        int64
	count        int
	nodes        []exprjit.Node
	colMap       [exprjit.MaxCols]int
	colNodeIdx   [exprjit.MaxCols]int32
	numCols      int
	nParams      int
	f64Params    [exprjit.MaxParams]float64
	nBitsets     int
	usesFloat    bool
	usesStrKeys  bool // true when StrView16 OR HashProbeSlot scratch ms is required
	usesStrCol   bool // true when d.keys must be materialized into StrViewCols[0]
	usesStrCI    bool // true when case-insensitive StrView16 op requires ASCII check
	strTgts      [exprjit.MaxStrViewCols]memoryStrTgtBind
	nStrTgts     int
	probes       [exprjit.MaxProbeTables]memoryProbeBind
	nProbes      int
	strProbes    [exprjit.MaxStrProbeTables]memoryStrProbeBind
	nStrProbes   int
	nullI64Node  int32
	nullF64Node  int32
	nullBoolNode int32
}

func (b *memoryExprBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *memoryExprBuilder) negateIf(idx int32, ok, negated bool) (int32, bool) {
	if !ok || !negated {
		return idx, ok
	}
	return b.push(exprjit.Unary(exprjit.OpNot, idx))
}

func (b *memoryExprBuilder) paramOrConst(v int64) (int32, bool) {
	if b.nParams < exprjit.MaxParams {
		s := b.nParams
		b.e.wireParams[s], b.nParams = v, s+1
		return b.push(exprjit.ParamI64(s))
	}
	return b.push(exprjit.ConstI64(v))
}

func (b *memoryExprBuilder) cmpConst(op exprjit.Op, lhs int32, v int64) (int32, bool) {
	rhs, ok := b.paramOrConst(v)
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(op, lhs, rhs))
}

func (b *memoryExprBuilder) chainOp(op exprjit.Op, acc, next int32) (int32, bool) {
	if acc < 0 {
		return next, true
	}
	return b.push(exprjit.Binary(op, acc, next))
}

func (b *memoryExprBuilder) colNode(slot int, allowDict bool) (int32, bool) {
	if (allowDict && !b.d.isCodeCol(slot)) || (!allowDict && !b.d.isIntCol(slot)) {
		return -1, false
	}
	for i := range b.numCols {
		if b.colMap[i] == slot {
			return b.colNodeIdx[i], true
		}
	}
	if b.numCols >= exprjit.MaxCols {
		return -1, false
	}
	b.colMap[b.numCols], b.e.wireCols[b.numCols] = slot, slot
	idx, ok := b.push(exprjit.ColRef(uint8(b.numCols)))
	if ok {
		b.colNodeIdx[b.numCols], b.numCols = idx, b.numCols+1
	}
	return idx, ok
}

func (b *memoryExprBuilder) emitDictMask(slot int, match func(string) bool) (int32, bool) {
	dict := b.d.fields[slot].text
	var mask [4]uint64
	for code := range len(dict.values) {
		if txt, _ := dict.values[code].Text(); match(txt) {
			mask[code>>6] |= 1 << uint(code&63)
		}
	}
	lhs, ok := b.colNode(slot, true)
	if !ok {
		return -1, false
	}
	return b.emitCodeSet(lhs, mask, len(dict.values))
}

func (b *memoryExprBuilder) boolConst(v bool) (int32, bool) {
	z, ok := b.push(exprjit.ConstI64(0))
	if !ok {
		return -1, false
	}
	if v {
		return b.push(exprjit.Binary(exprjit.OpEq, z, z))
	}
	return b.push(exprjit.Binary(exprjit.OpNe, z, z))
}

func (b *memoryExprBuilder) emitCodeSet(cNode int32, mask [4]uint64, totalCodes int) (int32, bool) {
	cnt := bits.OnesCount64(mask[0]) + bits.OnesCount64(mask[1]) + bits.OnesCount64(mask[2]) + bits.OnesCount64(mask[3])
	if cnt == 0 || cnt == totalCodes {
		return b.boolConst(cnt != 0)
	}
	if cnt == 1 {
		for w := range 4 {
			if mask[w] != 0 {
				return b.cmpConst(exprjit.OpEq, cNode, int64(w*64+bits.TrailingZeros64(mask[w])))
			}
		}
	}
	if (mask[1] | mask[2] | mask[3]) == 0 {
		return b.push(exprjit.InBitset64(cNode, 0, mask[0]))
	}
	if b.nBitsets >= exprjit.MaxBitsets {
		return -1, false
	}
	s := b.nBitsets
	b.e.wireBitsets[s], b.e.wireBitsetBits[s] = mask, uint64(totalCodes)
	b.nBitsets++
	return b.push(exprjit.BitsetSlot(uint8(s), cNode))
}

func (b *memoryExprBuilder) paramOrConstF64(f float64) (int32, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return -1, false
	}
	b.usesFloat = true
	if b.nParams < exprjit.MaxParams {
		s := b.nParams
		b.f64Params[s], b.nParams = f, s+1
		return b.push(exprjit.ParamF64(s))
	}
	return b.push(exprjit.F64Const(f))
}

func (b *memoryExprBuilder) nullNode(isFloat bool) (int32, bool) {
	if isFloat {
		if b.nullF64Node >= 0 {
			return b.nullF64Node, true
		}
		ni, ok := b.nullNode(false)
		if !ok {
			return -1, false
		}
		b.usesFloat = true
		fn, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ni))
		if ok {
			b.nullF64Node = fn
		}
		return fn, ok
	}
	if b.nullI64Node >= 0 {
		return b.nullI64Node, true
	}
	z, ok := b.push(exprjit.ConstI64(0))
	if !ok {
		return -1, false
	}
	ni, ok := b.push(exprjit.Binary(exprjit.OpNullIf, z, z))
	if ok {
		b.nullI64Node = ni
	}
	return ni, ok
}

func (b *memoryExprBuilder) nullBool() (int32, bool) {
	if b.nullBoolNode >= 0 {
		return b.nullBoolNode, true
	}
	ni, ok := b.nullNode(false)
	if !ok {
		return -1, false
	}
	z, ok := b.push(exprjit.ConstI64(0))
	if !ok {
		return -1, false
	}
	nb, ok := b.push(exprjit.Binary(exprjit.OpEq, ni, z))
	if ok {
		b.nullBoolNode = nb
	}
	return nb, ok
}

func (b *memoryExprBuilder) wrapInWithNull(hit int32, hasNull, ok bool) (int32, bool) {
	if !ok || !hasNull {
		return hit, ok
	}
	nb, okN := b.nullBool()
	if !okN {
		return -1, false
	}
	// OpOr(true, NULL) = true; OpOr(false, NULL) = NULL; OpOr(NULL, NULL) = NULL.
	return b.push(exprjit.Binary(exprjit.OpOr, hit, nb))
}

func (b *memoryExprBuilder) fillEvalInput(tbl *tempTable, exec *MemoryFastExecutor, in *exprjit.EvalInput) bool {
	in.RowCount = tbl.rows.count
	in.ParamsI64 = exec.wireParams
	in.ParamsF64 = b.f64Params
	for s := range b.nBitsets {
		in.Bitsets[s], in.BitsetSlotsBits[s] = exec.wireBitsets[s][:], exec.wireBitsetBits[s]
	}
	for c := range b.numCols {
		buf, okD := tbl.rows.decodeInt64ColumnInto(b.colMap[c], exec.cols[c])
		if !okD {
			return false
		}
		exec.cols[c], in.Cols[c] = buf, buf
	}
	return true
}

func (d *memoryColumns) newExprBuilder(args []any, first int64, count int, e *MemoryFastExecutor) memoryExprBuilder {
	return memoryExprBuilder{
		d: d, e: e, args: args, first: first, count: count,
		nodes: e.optNodes[:0], nullI64Node: -1, nullF64Node: -1, nullBoolNode: -1,
	}
}

func (d *memoryColumns) compileFilterExpr(where *sqlast.Expr, args []any, first int64, count int, e *MemoryFastExecutor) (int, int, int, bool) {
	if where == nil {
		e.optNodes = e.optNodes[:0]
		return -1, 0, 0, true
	}
	b := d.newExprBuilder(args, first, count, e)
	root, ok := b.lowerPred(where)
	if !ok || b.usesFloat || b.usesStrKeys || b.nProbes > 0 {
		e.optNodes = b.nodes[:0]
		return -1, 0, 0, false
	}
	e.optNodes = b.nodes
	return int(root), b.numCols, b.nBitsets, true
}

func constBoolFilterResult(exec *MemoryFastExecutor, numCols, filtNode int) (val, isConst bool) {
	if numCols != 0 || filtNode < 0 {
		return false, false
	}
	fn := exec.optNodes[filtNode]
	if (fn.Op == exprjit.OpEq || fn.Op == exprjit.OpNe) && fn.A == fn.B {
		return fn.Op == exprjit.OpEq, true
	}
	return false, false
}

func (d *memoryColumns) evalDirectFilterIndices(where *sqlast.Expr, args []any, tbl *tempTable, exec *MemoryFastExecutor) ([]uint32, bool) {
	if exec == nil {
		return nil, false
	}
	if where == nil {
		exec.optNodes = exec.optNodes[:0]
		exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
		for i := range tbl.rows.count {
			exec.idxOut[i] = uint32(i)
		}
		return exec.idxOut[:tbl.rows.count], true
	}
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	root, ok := b.lowerPred(where)
	if !ok {
		exec.optNodes = b.nodes[:0]
		return nil, false
	}
	exec.optNodes = b.nodes
	filtNode := int(root)
	if matchAll, isConst := constBoolFilterResult(exec, b.numCols, filtNode); isConst {
		if !matchAll {
			return exec.idxOut[:0], true
		}
		exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
		for i := range tbl.rows.count {
			exec.idxOut[i] = uint32(i)
		}
		return exec.idxOut[:tbl.rows.count], true
	}
	if b.numCols == 0 && filtNode >= 0 {
		if b.numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
			return nil, false
		}
		b.colMap[0] = exec.wireCols[0]
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: b.numCols, FilterNode: filtNode, ValueNode: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	if !b.usesFloat && !b.usesStrKeys {
		var nulls [exprjit.MaxCols][]uint64
		idxs, cnt, err := exec.evalFilterIndicesWithArgs(tbl, exec.wireCols[:b.numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, b.nBitsets)
		if err != nil {
			return nil, false
		}
		return idxs[:cnt], true
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !b.fillEvalInput(tbl, exec, in) {
		return nil, false
	}
	if b.usesStrKeys {
		ms := memoryF64ScratchPool.Get()
		defer memoryF64ScratchPool.Put(ms)
		if !b.populateStrKeys(ms, in) {
			return nil, false
		}
	}
	exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
	in.OutIndices = exec.idxOut[:tbl.rows.count]
	applyMemoryColRanges(&exec.wireProg, d, tbl.rows.first, tbl.rows.count, b.colMap[:b.numCols], &exec.wireColRanges)
	var res exprjit.EvalResult
	if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
		return nil, false
	}
	return exec.idxOut[:res.Count], true
}

func (d *memoryColumns) resolveDirectProjSlots(cols []sqlast.ResultColumn, buf []int) ([]int, bool) {
	slots := buf[:0]
	if len(cols) > len(buf) {
		slots = make([]int, 0, len(cols))
	}
	for i := range cols {
		if cols[i].Scalar != nil {
			if !isPureMemoryScalarProj(cols[i].Scalar) {
				return nil, false
			}
			slots = append(slots, -1)
			continue
		}
		s := d.colSlot(cols[i].Path)
		if s < 0 {
			return nil, false
		}
		slots = append(slots, s)
	}
	return slots, true
}

func (d *memoryColumns) evalOneMemoryDirectProj(
	tbl *tempTable, col *sqlast.ResultColumn, colIdx, width, maxInputs int, oid int32,
	args []any, exec *MemoryFastExecutor, in *exprjit.EvalInput,
	decoded *[exprjit.MaxCols]int, ms **memoryF64Scratch,
) bool {
	nRows := tbl.rows.count
	b := d.newExprBuilder(args, tbl.rows.first, nRows, exec)
	ev, ok := b.lowerScalarVal(col.Scalar, false)
	if !ok || b.numCols > maxInputs {
		return false
	}
	if ev.isFloat {
		if oid != pgDirectOIDFloat8 {
			return false
		}
	} else if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 && oid != pgDirectOIDJSON {
		return false
	}
	if b.numCols == 0 {
		if b.numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
			return false
		}
		b.colMap[0] = exec.wireCols[0]
	}
	sink := exprjit.SinkProjectI64
	if ev.isFloat {
		sink = exprjit.SinkProjectF64
	}
	exec.optNodes = b.nodes
	exec.wireProg = exprjit.Program{
		Nodes: exec.optNodes, NumCols: b.numCols,
		FilterNode: -1, ValueNode: int(ev.node), GroupCol: -1,
		Sink: sink, FloatMode: exprjit.FloatStrict,
	}
	in.ParamsI64 = exec.wireParams
	in.ParamsF64 = b.f64Params
	for c := range b.numCols {
		phys := b.colMap[c]
		if decoded[c] != phys {
			buf, okD := tbl.rows.decodeInt64ColumnInto(phys, exec.cols[width+c])
			if !okD {
				return false
			}
			exec.cols[width+c] = buf
			decoded[c] = phys
		}
		in.Cols[c] = exec.cols[width+c][:nRows]
	}
	if ev.isFloat {
		if *ms == nil {
			*ms = memoryF64ScratchPool.Get()
		}
		(*ms).outF64[colIdx] = growSlice((*ms).outF64[colIdx], nRows)
		(*ms).colF64Mask |= uint32(1) << uint(colIdx)
		in.OutI64 = nil
		in.OutF64 = (*ms).outF64[colIdx]
	} else {
		exec.cols[colIdx] = growSlice(exec.cols[colIdx], nRows)
		in.OutF64 = nil
		in.OutI64 = exec.cols[colIdx]
	}
	in.OutNulls = nil
	var msStr *memoryF64Scratch
	if b.usesStrKeys {
		msStr = memoryF64ScratchPool.Get()
		if !b.populateStrKeys(msStr, in) {
			memoryF64ScratchPool.Put(msStr)
			return false
		}
	}
	var res exprjit.EvalResult
	applyMemoryColRanges(&exec.wireProg, d, tbl.rows.first, nRows, b.colMap[:b.numCols], &exec.wireColRanges)
	evalErr := exec.ensureJIT().Eval(&exec.wireProg, in, &res)
	if msStr != nil {
		memoryF64ScratchPool.Put(msStr)
	}
	return evalErr == nil
}

func (d *memoryColumns) evalMemoryDirectProjections(
	tbl *tempTable, cols []sqlast.ResultColumn, slots []int, colOIDs []int32, args []any, exec *MemoryFastExecutor,
) (*memoryF64Scratch, bool) {
	width := len(slots)
	if exec == nil || width == 0 || width > memoryWireBinaryMaxCols || tbl.rows.count <= 0 {
		return nil, false
	}
	maxInputs := exprjit.MaxCols - width
	var decoded [exprjit.MaxCols]int
	for i := range maxInputs {
		decoded[i] = -1
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = tbl.rows.count
	var ms *memoryF64Scratch
	for i, s := range slots {
		if s >= 0 {
			continue
		}
		if !d.evalOneMemoryDirectProj(tbl, &cols[i], i, width, maxInputs, colOIDs[i], args, exec, in, &decoded, &ms) {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
	}
	return ms, true
}
