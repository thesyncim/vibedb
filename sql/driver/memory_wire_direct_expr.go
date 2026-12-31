package driver

import (
	"math"
	"math/bits"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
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
	nFloatParams int
	f64Params    [exprjit.MaxParams]float64
	nBitsets     int
	usesFloat    bool
	maxI64Prec   bool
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
		b.nFloatParams = b.nParams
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

func isASCIIBytes(s []byte) bool {
	var acc byte
	for _, ch := range s {
		acc |= ch
	}
	return acc < 0x80
}

func isASCIIString(s string) bool {
	var acc byte
	for i := range len(s) {
		acc |= s[i]
	}
	return acc < 0x80
}

func hasASCIIUpperBytes(s []byte) bool {
	for _, ch := range s {
		if ch >= 'A' && ch <= 'Z' {
			return true
		}
	}
	return false
}

type memoryLikeKind uint8

const (
	memLikeInvalid memoryLikeKind = iota
	memLikeAny
	memLikeExact
	memLikePrefix
	memLikeContains
)

// parseLikePatternSpan classifies escape-free, '_'-free LIKE/ILIKE patterns
// into exact, prefix ('pre%'), contains ('%sub%'), or wildcard-all ('%').
// Returns the byte span [start:end] of the literal needle within pat.
// Suffix-only ('%suf') and multi-wildcard ('a%b', '%a%b%') patterns return invalid.
func parseLikePatternSpan(pat string) (start, end int, kind memoryLikeKind) {
	for i := range len(pat) {
		if pat[i] == '\\' || pat[i] == '_' {
			return 0, 0, memLikeInvalid
		}
	}
	leadEnd := 0
	for leadEnd < len(pat) && pat[leadEnd] == '%' {
		leadEnd++
	}
	if leadEnd == len(pat) {
		if len(pat) == 0 {
			return 0, 0, memLikeExact
		}
		return 0, 0, memLikeAny
	}
	trailStart := len(pat)
	for trailStart > leadEnd && pat[trailStart-1] == '%' {
		trailStart--
	}
	for i := leadEnd; i < trailStart; i++ {
		if pat[i] == '%' {
			return 0, 0, memLikeInvalid
		}
	}
	hasLead := leadEnd > 0
	hasTrail := trailStart < len(pat)
	switch {
	case hasLead && hasTrail:
		return leadEnd, trailStart, memLikeContains
	case hasTrail:
		return leadEnd, trailStart, memLikePrefix
	case !hasLead:
		return leadEnd, trailStart, memLikeExact
	default:
		return 0, 0, memLikeInvalid
	}
}

func (b *memoryExprBuilder) bindStrTgt(lit string, argIdx int, likeMode uint8) (uint8, bool) {
	for i := range b.nStrTgts {
		tb := &b.strTgts[i]
		if tb.argIdx == argIdx && tb.likeMode == likeMode && (argIdx >= 0 || tb.lit == lit) {
			return tb.slot, true
		}
	}
	if b.nStrTgts >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(b.nStrTgts)
	b.strTgts[sl] = memoryStrTgtBind{argIdx: argIdx, slot: sl, likeMode: likeMode, lit: lit}
	b.nStrTgts++
	return sl, true
}

func (b *memoryExprBuilder) populateProbeTables(ms *memoryF64Scratch, in *exprjit.EvalInput) bool {
	for i := range b.nProbes {
		pb := &b.probes[i]
		keys := ms.tmpKeys[:0]
		for j := range pb.list {
			if pb.list[j].Kind == sqlast.OperandNull {
				continue
			}
			v, ok := columnInt(&pb.list[j], b.args)
			if !ok {
				return false
			}
			keys = append(keys, v)
		}
		ms.tmpKeys = keys
		ps := &ms.probes[pb.slot]
		if !ps.build(keys) {
			return false
		}
		in.ProbeSlotKeys[pb.slot] = ps.keys
		in.ProbeSlotOccupied[pb.slot] = ps.occ
	}
	return true
}

func (b *memoryExprBuilder) populateStrKeys(ms *memoryF64Scratch, in *exprjit.EvalInput) bool {
	if b.usesStrCol {
		if b.d.keys == nil {
			return false
		}
		ms.strViews = growSlice(ms.strViews, b.count)
		ms.strArena.Reset()
		var keyBuf [maxPageKeyBytes]byte
		for r := range b.count {
			key := b.d.keys.appendKey(keyBuf[:0], r)
			if b.usesStrCI && !isASCIIBytes(key) {
				return false
			}
			ms.strViews[r] = ms.strArena.Append(key)
		}
		in.StrViewCols[0] = ms.strViews[:b.count]
		in.StrViewArenas[0] = ms.strArena.Bytes()
		in.StrViewNulls[0] = nil
		for i := range b.nStrTgts {
			tb := &b.strTgts[i]
			if tb.argIdx < 0 {
				in.StrViewTargets[tb.slot] = byteview.Bytes(tb.lit)
				continue
			}
			if tb.argIdx >= len(b.args) {
				return false
			}
			val, ok := coerceDurableStringArg(b.args[tb.argIdx], ms.strTgts[tb.slot])
			ms.strTgts[tb.slot] = val
			if !ok {
				return false
			}
			if b.usesStrCI && !isASCIIBytes(val) {
				return false
			}
			switch tb.likeMode {
			case strTgtLikePrefix, strTgtLowerPrefix:
				pfx, isExact, okP := parsePurePrefixLikeBytes(val)
				if !okP || isExact {
					return false
				}
				if tb.likeMode == strTgtLowerPrefix && hasASCIIUpperBytes(pfx) {
					return false
				}
				val = pfx
			case strTgtLowerExact:
				if hasASCIIUpperBytes(val) {
					return false
				}
			}
			in.StrViewTargets[tb.slot] = val
		}
	}
	if b.nStrProbes > 0 {
		for i := range b.nStrProbes {
			sp := &b.strProbes[i]
			strs := ms.tmpStrs[:0]
			for j := range sp.list {
				if sp.list[j].Kind == sqlast.OperandNull {
					continue
				}
				s, ok := columnText(&sp.list[j], b.args)
				if !ok {
					return false
				}
				strs = append(strs, s)
			}
			ms.tmpStrs = strs
			if len(strs) == 0 {
				return false
			}
			exprjit.BuildStrProbeTableStringsInto(&ms.strProbes[sp.slot], strs)
			in.StrProbeTables[sp.slot] = ms.strProbes[sp.slot]
		}
	}
	if b.nProbes > 0 {
		return b.populateProbeTables(ms, in)
	}
	return true
}

func strViewLikeOp(kind memoryLikeKind, insensitive bool) (exprjit.StrView16Op, bool) {
	switch kind {
	case memLikeExact:
		if insensitive {
			return exprjit.StrOpIEq, true
		}
		return exprjit.StrOpEq, true
	case memLikePrefix:
		if insensitive {
			return exprjit.StrOpIPrefix, true
		}
		return exprjit.StrOpPrefix, true
	case memLikeContains:
		if insensitive {
			return exprjit.StrOpIContains, true
		}
		return exprjit.StrOpContains, true
	default:
		return exprjit.StrOpNone, false
	}
}

func (b *memoryExprBuilder) emitStrKeyCmp(sop exprjit.StrView16Op, lit string, argIdx int, likeMode uint8, ci, negated bool) (int32, bool) {
	tgtSlot, ok := b.bindStrTgt(lit, argIdx, likeMode)
	if !ok {
		return -1, false
	}
	b.usesStrKeys = true
	b.usesStrCol = true
	if ci {
		b.usesStrCI = true
	}
	idx, ok := b.push(exprjit.StrView16Cmp(0, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, negated)
}

func (b *memoryExprBuilder) lowerTextKeyPred(ex *sqlast.Expr, isLike bool) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	ci := isLike && ex.Insensitive
	if !isLike {
		sop, okOp := exprStrCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		if ex.Value.Kind == sqlast.OperandString {
			return b.emitStrKeyCmp(sop, ex.Value.Text, -1, strTgtExact, false, ex.Negated)
		}
		if ex.Value.Kind == sqlast.OperandParam && ex.Value.Ordinal >= 0 && ex.Value.Ordinal < len(b.args) {
			return b.emitStrKeyCmp(sop, "", ex.Value.Ordinal, strTgtExact, false, ex.Negated)
		}
		return -1, false
	}
	if ex.Value.Kind == sqlast.OperandString {
		if ci && !isASCIIString(ex.Value.Text) {
			return -1, false
		}
		start, end, kind := parseLikePatternSpan(ex.Value.Text)
		if kind == memLikeInvalid {
			return -1, false
		}
		if kind == memLikeAny {
			return b.boolConst(!ex.Negated)
		}
		sop, ok := strViewLikeOp(kind, ci)
		if !ok {
			return -1, false
		}
		return b.emitStrKeyCmp(sop, ex.Value.Text[start:end], -1, strTgtExact, ci, ex.Negated)
	}
	if ex.Value.Kind == sqlast.OperandParam && ex.Value.Ordinal >= 0 && ex.Value.Ordinal < len(b.args) {
		sop := exprjit.StrOpPrefix
		if ci {
			sop = exprjit.StrOpIPrefix
		}
		return b.emitStrKeyCmp(sop, "", ex.Value.Ordinal, strTgtLikePrefix, ci, ex.Negated)
	}
	return -1, false
}

func unwrapLowerCol(se *sqlast.ScalarExpr) (*sqlast.PathExpr, bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || !strings.EqualFold(se.Value.Text, "lower") || len(se.Whens) != 1 {
		return nil, false
	}
	arg := se.Whens[0].Result
	if arg == nil || arg.Kind != sqlast.ScalarPath || arg.Path == nil {
		return nil, false
	}
	return arg.Path, true
}

func (b *memoryExprBuilder) lowerLowerTextPred(path *sqlast.PathExpr, val *sqlast.Operand, isLike, negated bool) (int32, bool) {
	slot := b.d.colSlot(path)
	if slot < 0 {
		return -1, false
	}
	if slot == b.d.primary && b.d.keys != nil {
		if val.Kind == sqlast.OperandString {
			raw := byteview.Bytes(val.Text)
			if !isASCIIBytes(raw) {
				return -1, false
			}
			if !isLike {
				if hasASCIIUpperBytes(raw) {
					return b.boolConst(negated)
				}
				return b.emitStrKeyCmp(exprjit.StrOpIEq, val.Text, -1, strTgtExact, true, negated)
			}
			start, end, kind := parseLikePatternSpan(val.Text)
			if kind == memLikeInvalid {
				return -1, false
			}
			if kind == memLikeAny {
				return b.boolConst(!negated)
			}
			needle := val.Text[start:end]
			if hasASCIIUpperBytes(byteview.Bytes(needle)) {
				return b.boolConst(negated)
			}
			sop, ok := strViewLikeOp(kind, true)
			if !ok {
				return -1, false
			}
			return b.emitStrKeyCmp(sop, needle, -1, strTgtExact, true, negated)
		}
		if val.Kind == sqlast.OperandParam && val.Ordinal >= 0 && val.Ordinal < len(b.args) {
			if isLike {
				return b.emitStrKeyCmp(exprjit.StrOpIPrefix, "", val.Ordinal, strTgtLowerPrefix, true, negated)
			}
			return b.emitStrKeyCmp(exprjit.StrOpIEq, "", val.Ordinal, strTgtLowerExact, true, negated)
		}
		return -1, false
	}
	if !b.d.isCodeCol(slot) || b.d.fields[slot].text == nil {
		return -1, false
	}
	pat, ok := columnText(val, b.args)
	if !ok || !isASCIIString(pat) {
		return -1, false
	}
	dict := b.d.fields[slot].text
	for code := range len(dict.values) {
		txt, _ := dict.values[code].Text()
		if !isASCIIString(txt) {
			return -1, false
		}
	}
	if hasASCIIUpperBytes(byteview.Bytes(pat)) {
		return b.boolConst(negated)
	}
	if isLike {
		idx, ok := b.emitDictMask(slot, func(txt string) bool { return query.MatchLike(pat, txt, true) })
		return b.negateIf(idx, ok, negated)
	}
	idx, ok := b.emitDictMask(slot, func(txt string) bool { return strings.EqualFold(txt, pat) })
	return b.negateIf(idx, ok, negated)
}

func (b *memoryExprBuilder) lowerLowerComparePred(ex *sqlast.Expr) (int32, bool, bool) {
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false, false
	}
	path, isLeft := unwrapLowerCol(ex.ScalarLeft)
	var val *sqlast.Operand
	if isLeft && ex.ScalarRight != nil && ex.ScalarRight.Kind == sqlast.ScalarLiteral {
		val = &ex.ScalarRight.Value
	} else if rPath, isRight := unwrapLowerCol(ex.ScalarRight); isRight && ex.ScalarLeft != nil && ex.ScalarLeft.Kind == sqlast.ScalarLiteral {
		path = rPath
		val = &ex.ScalarLeft.Value
	} else {
		return -1, false, false
	}
	negated := ex.Negated != (ex.Op == sqlast.OpNe)
	idx, ok := b.lowerLowerTextPred(path, val, false, negated)
	return idx, ok, true
}

func parseInt64TextNoAlloc(s string) (int64, bool) {
	if len(s) == 0 || s == "-0" {
		return 0, false
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func (b *memoryExprBuilder) memoryIntOperand(op *sqlast.Operand) (int64, bool) {
	if op.Kind == sqlast.OperandNumber {
		return parseInt64TextNoAlloc(op.Text)
	}
	return columnInt(op, b.args)
}

func (b *memoryExprBuilder) memoryScalarIsFloatHint(se *sqlast.ScalarExpr) bool {
	if se == nil {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarLiteral:
		if se.Value.Kind == sqlast.OperandNumber {
			_, ok := parseInt64TextNoAlloc(se.Value.Text)
			return !ok
		}
	case sqlast.ScalarUnary:
		return b.memoryScalarIsFloatHint(se.Left)
	case sqlast.ScalarBinary:
		return b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	case sqlast.ScalarCase:
		if b.memoryScalarIsFloatHint(se.Else) {
			return true
		}
		for i := range se.Whens {
			if b.memoryScalarIsFloatHint(se.Whens[i].Result) {
				return true
			}
		}
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "sqrt") {
			return true
		}
		if strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return b.memoryScalarIsFloatHint(se.Whens[0].Result)
		}
	}
	return false
}

func (b *memoryExprBuilder) operandFloat(op *sqlast.Operand) (float64, bool) {
	if op.Kind == sqlast.OperandNumber {
		return coerceMemoryFloatText(op.Text)
	}
	if op.Kind == sqlast.OperandParam && op.Ordinal >= 0 && op.Ordinal < len(b.args) {
		f, ok := coerceDurableFloatArg(b.args[op.Ordinal])
		return f, ok && !math.IsInf(f, 0)
	}
	return 0, false
}

func (b *memoryExprBuilder) promoteMemoryFloat(ev memoryExprVal) (memoryExprVal, bool) {
	if ev.isFloat {
		return ev, true
	}
	if ev.isNull {
		b.usesFloat = true
		ni, ok := b.nullNode(true)
		return memoryExprVal{node: ni, isFloat: true, isNull: true}, ok
	}
	if ev.isConst {
		f := float64(ev.constI)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return memoryExprVal{}, false
		}
		ni, ok := b.push(exprjit.F64Const(f))
		return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, ok
	}
	if ev.loI < -(1<<53) || ev.hiI > (1<<53) {
		return memoryExprVal{}, false
	}
	b.usesFloat, b.maxI64Prec = true, true
	ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ev.node))
	return memoryExprVal{node: ni, isFloat: true}, ok
}

func (b *memoryExprBuilder) lowerScalarVal(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	if se == nil || se.TypedConstant {
		return memoryExprVal{}, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		slot := b.d.colSlot(se.Path)
		lo, hi, ok := b.d.intColBounds(slot, b.first, b.count)
		if !ok {
			return memoryExprVal{}, false
		}
		ni, ok := b.colNode(slot, false)
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, ok
	case sqlast.ScalarLiteral:
		if !hintFloat {
			if v, ok := b.memoryIntOperand(&se.Value); ok {
				ni, okN := b.paramOrConst(v)
				return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
			}
		}
		if f, ok := b.operandFloat(&se.Value); ok {
			ni, okN := b.paramOrConstF64(f)
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		return memoryExprVal{}, false
	case sqlast.ScalarUnary:
		if se.Op == sqlast.ScalarBitNot {
			if b.memoryScalarIsFloatHint(se.Left) {
				return memoryExprVal{}, false
			}
			sub, ok := b.lowerScalarVal(se.Left, false)
			if !ok || sub.isFloat {
				return memoryExprVal{}, false
			}
			if sub.isNull {
				ni, okN := b.nullNode(false)
				return memoryExprVal{node: ni, isNull: true}, okN
			}
			if sub.isConst {
				v := ^sub.constI
				ni, okN := b.push(exprjit.ConstI64(v))
				return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
			}
			kNeg1, okK := b.push(exprjit.ConstI64(-1))
			if !okK {
				return memoryExprVal{}, false
			}
			ni, okN := b.push(exprjit.Binary(exprjit.OpBitXor, sub.node, kNeg1))
			return memoryExprVal{node: ni, loI: ^sub.hiI, hiI: ^sub.loI}, okN
		}
		sub, ok := b.lowerScalarVal(se.Left, hintFloat)
		if !ok {
			return memoryExprVal{}, false
		}
		if se.Op == sqlast.ScalarPositive {
			return sub, true
		}
		if se.Op != sqlast.ScalarNegative {
			return memoryExprVal{}, false
		}
		if sub.isFloat {
			if sub.isConst {
				f := -sub.constF
				ni, okN := b.push(exprjit.F64Const(f))
				return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
			}
			ni, okN := b.push(exprjit.Unary(exprjit.OpF64Neg, sub.node))
			return memoryExprVal{node: ni, isFloat: true}, okN
		}
		if sub.loI == math.MinInt64 {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Unary(exprjit.OpNeg, sub.node))
		return memoryExprVal{node: ni, isConst: sub.isConst, constI: -sub.constI, loI: -sub.hiI, hiI: -sub.loI}, okN
	case sqlast.ScalarNull:
		ni, ok := b.nullNode(hintFloat)
		return memoryExprVal{node: ni, isFloat: hintFloat, isNull: true}, ok
	case sqlast.ScalarCase:
		return b.lowerScalarCase(se, hintFloat)
	case sqlast.ScalarBinary:
		switch se.Op {
		case sqlast.ScalarCoalesce:
			return b.lowerScalarCoalesce(se, hintFloat)
		case sqlast.ScalarNullIf:
			return b.lowerScalarNullIf(se, hintFloat)
		case sqlast.ScalarLeast, sqlast.ScalarGreatest:
			return b.lowerScalarMinMax(se, hintFloat, se.Op == sqlast.ScalarGreatest)
		case sqlast.ScalarDistinct, sqlast.ScalarNotDistinct:
			return b.lowerScalarDistinct(se, se.Op == sqlast.ScalarNotDistinct)
		case sqlast.ScalarShiftLeft, sqlast.ScalarShiftRight:
			if b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right) {
				return memoryExprVal{}, false
			}
			widthBits, okW := b.resolveShiftWidth(se.Left)
			if !okW {
				return memoryExprVal{}, false
			}
			lhs, ok1 := b.lowerScalarVal(se.Left, false)
			rhs, ok2 := b.lowerScalarVal(se.Right, false)
			if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
				return memoryExprVal{}, false
			}
			if lhs.isNull || rhs.isNull {
				ni, okN := b.nullNode(false)
				return memoryExprVal{node: ni, isNull: true}, okN
			}
			if !rhs.isConst || rhs.constI < 0 {
				return memoryExprVal{}, false
			}
			k := rhs.constI
			var op exprjit.Op
			var lo, hi int64
			if se.Op == sqlast.ScalarShiftRight {
				if k >= int64(widthBits) {
					k = int64(widthBits - 1)
				}
				op = exprjit.OpShr
				lo, hi = lhs.loI>>uint(k), lhs.hiI>>uint(k)
			} else {
				if k >= int64(widthBits) {
					return memoryExprVal{}, false
				}
				var okB bool
				lo, hi, okB = shiftLeftIntervalBounds(lhs.loI, lhs.hiI, k, widthBits)
				if !okB {
					return memoryExprVal{}, false
				}
				op = exprjit.OpShl
			}
			kNode, okK := b.push(exprjit.ConstI64(k))
			if !okK {
				return memoryExprVal{}, false
			}
			ni, okN := b.push(exprjit.Binary(op, lhs.node, kNode))
			return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
		case sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
			if b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right) {
				return memoryExprVal{}, false
			}
			lhs, ok1 := b.lowerScalarVal(se.Left, false)
			rhs, ok2 := b.lowerScalarVal(se.Right, false)
			if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
				return memoryExprVal{}, false
			}
			if lhs.isNull || rhs.isNull {
				ni, okN := b.nullNode(false)
				return memoryExprVal{node: ni, isNull: true}, okN
			}
			if se.Op == sqlast.ScalarModulo {
				if !rhs.isConst || rhs.constI == 0 {
					return memoryExprVal{}, false
				}
				lo, hi, okB := modIntervalBounds(lhs.loI, lhs.hiI, rhs.constI)
				if !okB {
					return memoryExprVal{}, false
				}
				ni, okN := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
				return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
			}
			op, lo, hi, ok := scalarBinaryOpBounds(se.Op, lhs.loI, lhs.hiI, rhs.loI, rhs.hiI)
			if !ok {
				return memoryExprVal{}, false
			}
			ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
			return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
		}
		wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
		lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
		rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
		if !ok1 || !ok2 {
			return memoryExprVal{}, false
		}
		if lhs.isNull || rhs.isNull {
			isF := wantFloat || lhs.isFloat || rhs.isFloat
			ni, okN := b.nullNode(isF)
			return memoryExprVal{node: ni, isFloat: isF, isNull: true}, okN
		}
		if lhs.isFloat || rhs.isFloat {
			var ok bool
			if lhs, ok = b.promoteMemoryFloat(lhs); !ok {
				return memoryExprVal{}, false
			}
			if rhs, ok = b.promoteMemoryFloat(rhs); !ok {
				return memoryExprVal{}, false
			}
			if se.Op == sqlast.ScalarDivide && (!rhs.isConst || rhs.constF == 0 || math.IsNaN(rhs.constF) || math.IsInf(rhs.constF, 0)) {
				return memoryExprVal{}, false
			}
			op, okOp := scalarFloatOp(se.Op)
			if !okOp {
				return memoryExprVal{}, false
			}
			ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
			return memoryExprVal{node: ni, isFloat: true}, okN
		}
		if se.Op == sqlast.ScalarDivide {
			if !rhs.isConst || rhs.constI == 0 || (rhs.constI == -1 && lhs.loI == math.MinInt64) {
				return memoryExprVal{}, false
			}
			q0, q1 := lhs.loI/rhs.constI, lhs.hiI/rhs.constI
			ni, okN := b.push(exprjit.Node{Op: exprjit.OpDivConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
			return memoryExprVal{node: ni, loI: min(q0, q1), hiI: max(q0, q1)}, okN
		}
		op, lo, hi, ok := scalarBinaryOpBounds(se.Op, lhs.loI, lhs.hiI, rhs.loI, rhs.hiI)
		if !ok {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
	case sqlast.ScalarFunc:
		return b.lowerScalarFunc(se)
	default:
		return memoryExprVal{}, false
	}
}

func (b *memoryExprBuilder) lowerScalarFunc(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if se.Value.Kind != sqlast.OperandString {
		return memoryExprVal{}, false
	}
	name := se.Value.Text
	switch {
	case strings.EqualFold(name, "abs"):
		if len(se.Whens) != 1 || se.Whens[0].Result == nil {
			return memoryExprVal{}, false
		}
		sub, ok := b.lowerScalarVal(se.Whens[0].Result, b.memoryScalarIsFloatHint(se.Whens[0].Result))
		if !ok {
			return memoryExprVal{}, false
		}
		if sub.isNull {
			return sub, true
		}
		if sub.isFloat {
			b.usesFloat = true
			if sub.isConst {
				f := math.Abs(sub.constF)
				ni, okN := b.push(exprjit.F64Const(f))
				return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
			}
			ni, okN := b.push(exprjit.Unary(exprjit.OpF64Abs, sub.node))
			return memoryExprVal{node: ni, isFloat: true}, okN
		}
		if sub.loI == math.MinInt64 {
			return memoryExprVal{}, false
		}
		var lo, hi int64
		switch {
		case sub.loI >= 0:
			lo, hi = sub.loI, sub.hiI
		case sub.hiI <= 0:
			lo, hi = -sub.hiI, -sub.loI
		default:
			lo, hi = 0, max(-sub.loI, sub.hiI)
		}
		if sub.isConst {
			v := sub.constI
			if v < 0 {
				v = -v
			}
			ni, okN := b.paramOrConst(v)
			return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
		}
		ni, okN := b.push(exprjit.Unary(exprjit.OpAbs, sub.node))
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
	case strings.EqualFold(name, "sqrt"):
		if len(se.Whens) != 1 || se.Whens[0].Result == nil {
			return memoryExprVal{}, false
		}
		sub, ok := b.lowerScalarVal(se.Whens[0].Result, b.memoryScalarIsFloatHint(se.Whens[0].Result))
		if !ok {
			return memoryExprVal{}, false
		}
		if sub.isNull {
			ni, okN := b.nullNode(true)
			return memoryExprVal{node: ni, isFloat: true, isNull: true}, okN
		}
		if sub.isFloat {
			// memoryExprVal has no float interval tracking for non-const
			// float expressions; require non-negative const so negative
			// inputs fall back cleanly to PostgreSQL error 2201E.
			if !sub.isConst || sub.constF < 0 || math.IsNaN(sub.constF) || math.IsInf(sub.constF, 0) {
				return memoryExprVal{}, false
			}
			f := math.Sqrt(sub.constF)
			b.usesFloat = true
			ni, okN := b.push(exprjit.F64Const(f))
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		if sub.loI < 0 {
			return memoryExprVal{}, false
		}
		if sub.isConst {
			f := math.Sqrt(float64(sub.constI))
			b.usesFloat = true
			ni, okN := b.push(exprjit.F64Const(f))
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		if sub, ok = b.promoteMemoryFloat(sub); !ok {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Unary(exprjit.OpF64Sqrt, sub.node))
		return memoryExprVal{node: ni, isFloat: true}, okN
	case strings.EqualFold(name, "mod"):
		if len(se.Whens) != 2 || se.Whens[0].Result == nil || se.Whens[1].Result == nil {
			return memoryExprVal{}, false
		}
		if b.memoryScalarIsFloatHint(se.Whens[0].Result) || b.memoryScalarIsFloatHint(se.Whens[1].Result) {
			return memoryExprVal{}, false
		}
		lhs, ok1 := b.lowerScalarVal(se.Whens[0].Result, false)
		rhs, ok2 := b.lowerScalarVal(se.Whens[1].Result, false)
		if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
			return memoryExprVal{}, false
		}
		if lhs.isNull || rhs.isNull {
			ni, okN := b.nullNode(false)
			return memoryExprVal{node: ni, isNull: true}, okN
		}
		if !rhs.isConst || rhs.constI == 0 {
			return memoryExprVal{}, false
		}
		lo, hi, okB := modIntervalBounds(lhs.loI, lhs.hiI, rhs.constI)
		if !okB {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
	default:
		return memoryExprVal{}, false
	}
}

func (b *memoryExprBuilder) pairFloatPromote(lhs, rhs memoryExprVal) (memoryExprVal, memoryExprVal, bool, bool) {
	if !lhs.isFloat && !rhs.isFloat {
		return lhs, rhs, false, true
	}
	var ok bool
	if lhs, ok = b.promoteMemoryFloat(lhs); !ok {
		return memoryExprVal{}, memoryExprVal{}, false, false
	}
	if rhs, ok = b.promoteMemoryFloat(rhs); !ok {
		return memoryExprVal{}, memoryExprVal{}, false, false
	}
	return lhs, rhs, true, true
}

func (b *memoryExprBuilder) lowerScalarCoalesce(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if lhs.isNull {
		if rhs.isNull {
			return rhs, true
		}
		if lhs.isFloat || rhs.isFloat {
			return b.promoteMemoryFloat(rhs)
		}
		return rhs, true
	}
	if rhs.isNull {
		if lhs.isFloat || rhs.isFloat {
			return b.promoteMemoryFloat(lhs)
		}
		return lhs, true
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	op := exprjit.OpCoalesce
	if isF {
		op = exprjit.OpF64Coalesce
	}
	ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	return memoryExprVal{node: ni, isFloat: isF, loI: min(lhs.loI, rhs.loI), hiI: max(lhs.hiI, rhs.hiI)}, okN
}

func (b *memoryExprBuilder) lowerScalarNullIf(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if lhs.isNull || rhs.isNull {
		if (lhs.isFloat || rhs.isFloat) && !lhs.isFloat {
			return b.promoteMemoryFloat(lhs)
		}
		return lhs, true
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	if isF {
		eq, okE := b.push(exprjit.Binary(exprjit.OpF64Eq, lhs.node, rhs.node))
		nl, okL := b.nullNode(true)
		if !okE || !okL {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Ternary(exprjit.OpF64Select, eq, nl, lhs.node))
		return memoryExprVal{node: ni, isFloat: true}, okN
	}
	ni, okN := b.push(exprjit.Binary(exprjit.OpNullIf, lhs.node, rhs.node))
	return memoryExprVal{node: ni, loI: lhs.loI, hiI: lhs.hiI}, okN
}

func (b *memoryExprBuilder) lowerScalarMinMax(se *sqlast.ScalarExpr, hintFloat, isMax bool) (memoryExprVal, bool) {
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if lhs.isNull {
		if rhs.isNull {
			return rhs, true
		}
		if lhs.isFloat || rhs.isFloat {
			return b.promoteMemoryFloat(rhs)
		}
		return rhs, true
	}
	if rhs.isNull {
		if lhs.isFloat || rhs.isFloat {
			return b.promoteMemoryFloat(lhs)
		}
		return lhs, true
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	// PostgreSQL LEAST/GREATEST ignore NULLs: LEAST(NULL, 5) = 5.
	// Coalesce(Coalesce(Min2/Max2(a, b), a), b) returns the non-NULL operand
	// when one is NULL, and NULL only when both are NULL.
	mmOp, coOp := exprjit.OpMin2, exprjit.OpCoalesce
	if isMax {
		mmOp = exprjit.OpMax2
	}
	if isF {
		mmOp, coOp = exprjit.OpF64Min2, exprjit.OpF64Coalesce
		if isMax {
			mmOp = exprjit.OpF64Max2
		}
	}
	m, okM := b.push(exprjit.Binary(mmOp, lhs.node, rhs.node))
	if !okM {
		return memoryExprVal{}, false
	}
	r1, okR1 := b.push(exprjit.Binary(coOp, m, lhs.node))
	if !okR1 {
		return memoryExprVal{}, false
	}
	r2, okR2 := b.push(exprjit.Binary(coOp, r1, rhs.node))
	return memoryExprVal{node: r2, isFloat: isF, loI: min(lhs.loI, rhs.loI), hiI: max(lhs.hiI, rhs.hiI)}, okR2
}

func (b *memoryExprBuilder) lowerScalarDistinct(se *sqlast.ScalarExpr, notDistinct bool) (memoryExprVal, bool) {
	wantFloat := b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	var idx int32
	if isF {
		na, ok1 := b.push(exprjit.Unary(exprjit.OpF64IsNull, lhs.node))
		nb, ok2 := b.push(exprjit.Unary(exprjit.OpF64IsNull, rhs.node))
		if !ok1 || !ok2 {
			return memoryExprVal{}, false
		}
		bothNull, ok3 := b.push(exprjit.Binary(exprjit.OpAnd, na, nb))
		anyNull, ok4 := b.push(exprjit.Binary(exprjit.OpOr, na, nb))
		notBoth, ok5 := b.push(exprjit.Unary(exprjit.OpNot, bothNull))
		oneNull, ok6 := b.push(exprjit.Binary(exprjit.OpAnd, anyNull, notBoth))
		ne, ok7 := b.push(exprjit.Binary(exprjit.OpF64Ne, lhs.node, rhs.node))
		if !ok3 || !ok4 || !ok5 || !ok6 || !ok7 {
			return memoryExprVal{}, false
		}
		idx, ok = b.push(exprjit.Ternary(exprjit.OpSelect, anyNull, oneNull, ne))
	} else {
		idx, ok = b.push(exprjit.Binary(exprjit.OpIsDistinctFrom, lhs.node, rhs.node))
	}
	idx, ok = b.negateIf(idx, ok, notDistinct)
	return memoryExprVal{node: idx, loI: 0, hiI: 1}, ok
}

func (b *memoryExprBuilder) lowerScalarCase(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	if len(se.Whens) == 0 {
		return memoryExprVal{}, false
	}
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Else)
	for i := range se.Whens {
		if b.memoryScalarIsFloatHint(se.Whens[i].Result) {
			wantFloat = true
			break
		}
	}
	var selVal memoryExprVal
	if se.Left != nil {
		var ok bool
		selVal, ok = b.lowerScalarVal(se.Left, false)
		if !ok {
			return memoryExprVal{}, false
		}
	}
	var acc memoryExprVal
	var ok bool
	if se.Else != nil {
		acc, ok = b.lowerScalarVal(se.Else, wantFloat)
		if !ok {
			return memoryExprVal{}, false
		}
	} else {
		ni, okN := b.nullNode(wantFloat)
		if !okN {
			return memoryExprVal{}, false
		}
		acc = memoryExprVal{node: ni, isFloat: wantFloat, isNull: true}
	}
	haveBound := !acc.isNull && !acc.isFloat
	loI, hiI := acc.loI, acc.hiI
	for i := len(se.Whens) - 1; i >= 0; i-- {
		arm := &se.Whens[i]
		var condNode int32
		if se.Left == nil {
			condNode, ok = b.lowerPred(arm.Predicate)
		} else {
			mv, okM := b.lowerScalarVal(arm.Match, selVal.isFloat)
			if !okM {
				return memoryExprVal{}, false
			}
			lv, rv, isF, okP := b.pairFloatPromote(selVal, mv)
			if !okP {
				return memoryExprVal{}, false
			}
			cmpOp := exprjit.OpEq
			if isF {
				cmpOp = exprjit.OpF64Eq
			}
			condNode, ok = b.push(exprjit.Binary(cmpOp, lv.node, rv.node))
		}
		if !ok {
			return memoryExprVal{}, false
		}
		tv, okT := b.lowerScalarVal(arm.Result, wantFloat || acc.isFloat)
		if !okT {
			return memoryExprVal{}, false
		}
		var isF, okP bool
		tv, acc, isF, okP = b.pairFloatPromote(tv, acc)
		if !okP {
			return memoryExprVal{}, false
		}
		selOp := exprjit.OpSelect
		if isF {
			selOp = exprjit.OpF64Select
		}
		ni, okN := b.push(exprjit.Ternary(selOp, condNode, tv.node, acc.node))
		if !okN {
			return memoryExprVal{}, false
		}
		if !isF && !tv.isNull {
			if !haveBound {
				loI, hiI, haveBound = tv.loI, tv.hiI, true
			} else {
				loI, hiI = min(loI, tv.loI), max(hiI, tv.hiI)
			}
		}
		acc = memoryExprVal{node: ni, isFloat: isF, isNull: tv.isNull && acc.isNull, loI: loI, hiI: hiI}
	}
	return acc, true
}

func coerceMemoryFloatText(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func (b *memoryExprBuilder) lowerScalarInt(se *sqlast.ScalarExpr) (int32, int64, int64, bool) {
	ev, ok := b.lowerScalarVal(se, false)
	if !ok || ev.isFloat {
		return -1, 0, 0, false
	}
	return ev.node, ev.loI, ev.hiI, true
}

func (b *memoryExprBuilder) resolveShiftWidth(se *sqlast.ScalarExpr) (uint8, bool) {
	if b.d == nil || b.d.schema == nil {
		return 0, false
	}
	schema := b.d.schema
	t, ok := resolveScalarIntSQLType(se, func(segments []sqlast.Segment) sqlast.SQLType {
		var buf [128]byte
		path := sqlast.PathExpr{Segments: segments}
		ptr := byteview.String(path.AppendPointer(buf[:0]))
		for i := range schema.Fields {
			if f := &schema.Fields[i]; f.Path == ptr {
				return columnSQLType(f.SQLType, f.ExactNumeric, jsonTypeFromStore(store.SchemaType(f.Types)))
			}
		}
		return sqlast.SQLTypeUnknown
	})
	if !ok {
		return 0, false
	}
	return intSQLTypeWidthBits(t)
}

func scalarBinaryOpBounds(sop sqlast.ScalarOp, aLo, aHi, bLo, bHi int64) (exprjit.Op, int64, int64, bool) {
	switch sop {
	case sqlast.ScalarAdd:
		lo, ok := addI64Exact(aLo, bLo)
		hi, ok2 := addI64Exact(aHi, bHi)
		return exprjit.OpAdd, lo, hi, ok && ok2
	case sqlast.ScalarSubtract:
		lo, ok := subI64Exact(aLo, bHi)
		hi, ok2 := subI64Exact(aHi, bLo)
		return exprjit.OpSub, lo, hi, ok && ok2
	case sqlast.ScalarMultiply:
		lo, hi, ok := mulIntervalExact(aLo, aHi, bLo, bHi)
		return exprjit.OpMul, lo, hi, ok
	case sqlast.ScalarBitAnd:
		switch {
		case aLo >= 0 && bLo >= 0:
			return exprjit.OpBitAnd, 0, min(aHi, bHi), true
		case aLo >= 0:
			return exprjit.OpBitAnd, 0, aHi, true
		case bLo >= 0:
			return exprjit.OpBitAnd, 0, bHi, true
		default:
			return exprjit.OpBitAnd, math.MinInt64, math.MaxInt64, true
		}
	case sqlast.ScalarBitOr:
		return exprjit.OpBitOr, math.MinInt64, math.MaxInt64, true
	case sqlast.ScalarBitXor:
		return exprjit.OpBitXor, math.MinInt64, math.MaxInt64, true
	default:
		return 0, 0, 0, false
	}
}

func (b *memoryExprBuilder) lowerCompare(ex *sqlast.Expr) (int32, bool) {
	op, opOK := exprCompareOp(ex.Op)
	if !opOK {
		return -1, false
	}
	lhsSlot := b.d.colSlot(ex.Path)
	if lhsSlot == b.d.primary && b.d.keys != nil {
		return b.lowerTextKeyPred(ex, false)
	}
	if ex.RightPath != nil {
		lhs, ok1 := b.colNode(lhsSlot, false)
		rhs, ok2 := b.colNode(b.d.colSlot(ex.RightPath), false)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if !b.d.isCodeCol(lhsSlot) {
		return -1, false
	}
	if dict := b.d.fields[lhsSlot].text; dict != nil {
		s, ok := columnText(&ex.Value, b.args)
		if !ok {
			return -1, false
		}
		var idx int32
		if op == exprjit.OpEq || op == exprjit.OpNe {
			lhs, ok := b.colNode(lhsSlot, true)
			if !ok {
				return -1, false
			}
			if code, found := dict.codes.GetString(s); found {
				idx, ok = b.cmpConst(op, lhs, int64(code))
			} else {
				idx, ok = b.boolConst(op == exprjit.OpNe)
			}
			return b.negateIf(idx, ok, ex.Negated)
		}
		idx, ok = b.emitDictMask(lhsSlot, func(txt string) bool {
			c := strings.Compare(txt, s)
			return (op == exprjit.OpLt && c < 0) || (op == exprjit.OpLe && c <= 0) ||
				(op == exprjit.OpGt && c > 0) || (op == exprjit.OpGe && c >= 0)
		})
		return b.negateIf(idx, ok, ex.Negated)
	}
	if rhsVal, okV := b.memoryIntOperand(&ex.Value); okV {
		lhs, ok := b.colNode(lhsSlot, false)
		if !ok {
			return -1, false
		}
		idx, ok := b.cmpConst(op, lhs, rhsVal)
		return b.negateIf(idx, ok, ex.Negated)
	}
	lo, hi, okB := b.d.intColBounds(lhsSlot, b.first, b.count)
	rhsF, okF := b.operandFloat(&ex.Value)
	if !okB || !okF {
		return -1, false
	}
	lhsNode, ok := b.colNode(lhsSlot, false)
	if !ok {
		return -1, false
	}
	lhsF, ok := b.promoteMemoryFloat(memoryExprVal{node: lhsNode, loI: lo, hiI: hi})
	if !ok {
		return -1, false
	}
	rhsNode, ok := b.paramOrConstF64(rhsF)
	if !ok {
		return -1, false
	}
	fop := exprjit.OpF64Eq + (op - exprjit.OpEq)
	idx, ok := b.push(exprjit.Binary(fop, lhsF.node, rhsNode))
	return b.negateIf(idx, ok, ex.Negated)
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

func (b *memoryExprBuilder) lowerInStrKey(ex *sqlast.Expr) (int32, bool) {
	hasNull := false
	nNonNull := 0
	for i := range ex.List {
		op := &ex.List[i]
		if op.Kind == sqlast.OperandNull {
			if ex.Negated {
				return -1, false
			}
			hasNull = true
			continue
		}
		if op.Kind != sqlast.OperandString && (op.Kind != sqlast.OperandParam || op.Ordinal < 0 || op.Ordinal >= len(b.args)) {
			return -1, false
		}
		nNonNull++
	}
	if nNonNull == 0 {
		if hasNull {
			return b.nullBool()
		}
		return b.boolConst(ex.Negated)
	}
	if (nNonNull > exprjit.MaxStrViewCols || b.nStrTgts+nNonNull > exprjit.MaxStrViewCols) && b.nStrProbes < exprjit.MaxStrProbeTables {
		slot := uint8(b.nStrProbes)
		b.strProbes[slot] = memoryStrProbeBind{list: ex.List, slot: slot}
		b.nStrProbes++
		b.usesStrKeys = true
		b.usesStrCol = true
		hit, ok := b.push(exprjit.StrViewHashProbe(0, int(slot)))
		if hasNull {
			return b.wrapInWithNull(hit, true, ok)
		}
		return b.negateIf(hit, ok, ex.Negated)
	}
	acc := int32(-1)
	for i := range ex.List {
		if ex.List[i].Kind == sqlast.OperandNull {
			continue
		}
		var idx int32
		var ok bool
		if ex.List[i].Kind == sqlast.OperandString {
			idx, ok = b.emitStrKeyCmp(exprjit.StrOpEq, ex.List[i].Text, -1, strTgtExact, false, false)
		} else {
			idx, ok = b.emitStrKeyCmp(exprjit.StrOpEq, "", ex.List[i].Ordinal, strTgtExact, false, false)
		}
		if !ok {
			return -1, false
		}
		if acc, ok = b.chainOp(exprjit.OpOr, acc, idx); !ok {
			return -1, false
		}
	}
	if hasNull {
		return b.wrapInWithNull(acc, true, true)
	}
	return b.negateIf(acc, true, ex.Negated)
}

func (b *memoryExprBuilder) lowerIn(ex *sqlast.Expr) (int32, bool) {
	slot := b.d.colSlot(ex.Path)
	if len(ex.List) == 0 {
		idx, ok := b.boolConst(false)
		return b.negateIf(idx, ok, ex.Negated)
	}
	if slot == b.d.primary && b.d.keys != nil {
		return b.lowerInStrKey(ex)
	}
	if !b.d.isCodeCol(slot) {
		return -1, false
	}
	if dict := b.d.fields[slot].text; dict != nil {
		var mask [4]uint64
		hasNull := false
		nonNullCount := 0
		for i := range ex.List {
			if ex.List[i].Kind == sqlast.OperandNull {
				if ex.Negated {
					return -1, false
				}
				hasNull = true
				continue
			}
			s, ok := columnText(&ex.List[i], b.args)
			if !ok {
				return -1, false
			}
			nonNullCount++
			if code, found := dict.codes.GetString(s); found {
				mask[code>>6] |= 1 << uint(code&63)
			}
		}
		if nonNullCount == 0 && hasNull {
			return b.nullBool()
		}
		lhs, ok := b.colNode(slot, true)
		if !ok {
			return -1, false
		}
		idx, ok := b.emitCodeSet(lhs, mask, len(dict.values))
		if hasNull {
			return b.wrapInWithNull(idx, true, ok)
		}
		return b.negateIf(idx, ok, ex.Negated)
	}
	var valsBuf [8]int64
	vals := valsBuf[:0]
	var minV, maxV int64
	hasNull := false
	nNonNull := 0
	for i := range ex.List {
		if ex.List[i].Kind == sqlast.OperandNull {
			if ex.Negated {
				return -1, false
			}
			hasNull = true
			continue
		}
		v, ok := columnInt(&ex.List[i], b.args)
		if !ok {
			return -1, false
		}
		if nNonNull == 0 {
			minV, maxV = v, v
		} else {
			minV, maxV = min(minV, v), max(maxV, v)
		}
		nNonNull++
		if len(vals) < len(valsBuf) {
			vals = append(vals, v)
		}
	}
	if nNonNull == 0 {
		if hasNull {
			return b.nullBool()
		}
		return b.boolConst(ex.Negated)
	}
	lhs, ok := b.colNode(slot, false)
	if !ok {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for i := range ex.List {
			if ex.List[i].Kind == sqlast.OperandNull {
				continue
			}
			v, _ := columnInt(&ex.List[i], b.args)
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		idx, ok := b.push(exprjit.InBitset64(lhs, minV, mask))
		if hasNull {
			return b.wrapInWithNull(idx, true, ok)
		}
		return b.negateIf(idx, ok, ex.Negated)
	}
	if nNonNull <= len(valsBuf) {
		acc := int32(-1)
		for _, v := range vals {
			eq, ok := b.cmpConst(exprjit.OpEq, lhs, v)
			if !ok {
				return -1, false
			}
			if acc, ok = b.chainOp(exprjit.OpOr, acc, eq); !ok {
				return -1, false
			}
		}
		if hasNull {
			return b.wrapInWithNull(acc, true, true)
		}
		return b.negateIf(acc, true, ex.Negated)
	}
	if b.nProbes >= exprjit.MaxProbeTables {
		return -1, false
	}
	ps := uint8(b.nProbes)
	b.probes[ps] = memoryProbeBind{list: ex.List, slot: ps}
	b.nProbes++
	b.usesStrKeys = true
	hit, ok := b.push(exprjit.HashProbeSlotExists(ps, lhs))
	if hasNull {
		return b.wrapInWithNull(hit, true, ok)
	}
	return b.negateIf(hit, ok, ex.Negated)
}

func (b *memoryExprBuilder) lowerPred(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil {
		return -1, false
	}
	switch ex.Kind {
	case sqlast.ExprCompare:
		return b.lowerCompare(ex)
	case sqlast.ExprConstant:
		if ex.Value.Kind == sqlast.OperandBool {
			return b.boolConst(ex.Value.Bool != ex.Negated)
		}
		if ex.Value.Kind == sqlast.OperandNull {
			return b.nullBool()
		}
		return -1, false
	case sqlast.ExprScalarCompare:
		if idx, ok, matched := b.lowerLowerComparePred(ex); matched {
			return idx, ok
		}
		op, opOK := exprCompareOp(ex.Op)
		if !opOK {
			return -1, false
		}
		wantFloat := b.memoryScalarIsFloatHint(ex.ScalarLeft) || b.memoryScalarIsFloatHint(ex.ScalarRight)
		lhs, ok1 := b.lowerScalarVal(ex.ScalarLeft, wantFloat)
		rhs, ok2 := b.lowerScalarVal(ex.ScalarRight, wantFloat)
		if !ok1 || !ok2 {
			return -1, false
		}
		if lhs.isNull || rhs.isNull {
			return b.nullBool()
		}
		if lhs.isFloat || rhs.isFloat {
			var ok bool
			if lhs, ok = b.promoteMemoryFloat(lhs); !ok {
				return -1, false
			}
			if rhs, ok = b.promoteMemoryFloat(rhs); !ok {
				return -1, false
			}
			op = exprjit.OpF64Eq + (op - exprjit.OpEq)
		}
		idx, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprScalarIsNull:
		if ex.ScalarLeft == nil {
			return -1, false
		}
		if ex.ScalarLeft.Kind == sqlast.ScalarPath {
			if b.d.colSlot(ex.ScalarLeft.Path) < 0 {
				return -1, false
			}
			return b.boolConst(ex.Negated)
		}
		ev, ok := b.lowerScalarVal(ex.ScalarLeft, false)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if ex.Negated {
			op = exprjit.OpIsNotNull
		}
		if ev.isFloat {
			op = exprjit.OpF64IsNull
			if ex.Negated {
				op = exprjit.OpF64IsNotNull
			}
		}
		return b.push(exprjit.Unary(op, ev.node))
	case sqlast.ExprScalarTruth:
		if ex.ScalarLeft == nil || ex.ScalarLeft.Kind != sqlast.ScalarBinary || !ex.ScalarLeft.Op.NullSafeComparison() {
			return -1, false
		}
		ev, ok := b.lowerScalarVal(ex.ScalarLeft, false)
		return b.negateIf(ev.node, ok, ex.Negated)
	case sqlast.ExprIsNull:
		if b.d.colSlot(ex.Path) < 0 {
			return -1, false
		}
		// memoryColumns stores strictly non-null columns and primary keys.
		return b.boolConst(ex.Negated)
	case sqlast.ExprIn:
		return b.lowerIn(ex)
	case sqlast.ExprLike:
		if ex.ScalarLeft != nil {
			path, ok := unwrapLowerCol(ex.ScalarLeft)
			if !ok {
				return -1, false
			}
			return b.lowerLowerTextPred(path, &ex.Value, true, ex.Negated)
		}
		slot := b.d.colSlot(ex.Path)
		if slot == b.d.primary && b.d.keys != nil {
			return b.lowerTextKeyPred(ex, true)
		}
		if !b.d.isCodeCol(slot) || b.d.fields[slot].text == nil {
			return -1, false
		}
		pat, ok := columnText(&ex.Value, b.args)
		if !ok {
			return -1, false
		}
		idx, ok := b.emitDictMask(slot, func(txt string) bool { return query.MatchLike(pat, txt, ex.Insensitive) })
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprBetween:
		if len(ex.List) != 2 || ex.RightPath != nil {
			return -1, false
		}
		lhs, ok := b.colNode(b.d.colSlot(ex.Path), false)
		loVal, ok1 := columnInt(&ex.List[0], b.args)
		hiVal, ok2 := columnInt(&ex.List[1], b.args)
		if !ok || !ok1 || !ok2 {
			return -1, false
		}
		lo, ok1 := b.paramOrConst(loVal)
		hi, ok2 := b.paramOrConst(hiVal)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Ternary(exprjit.OpBetween, lhs, lo, hi))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(ex.Kids) == 0 {
			return -1, false
		}
		comb := exprjit.OpAnd
		if ex.Kind == sqlast.ExprOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for i := range ex.Kids {
			sub, ok := b.lowerPred(ex.Kids[i])
			if !ok {
				return -1, false
			}
			if acc, ok = b.chainOp(comb, acc, sub); !ok {
				return -1, false
			}
		}
		return acc, true
	case sqlast.ExprNot:
		if len(ex.Kids) != 1 {
			return -1, false
		}
		sub, ok := b.lowerPred(ex.Kids[0])
		return b.negateIf(sub, ok, true)
	default:
		return -1, false
	}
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
	filtNode, numCols, nBitsets := int(root), b.numCols, b.nBitsets
	if matchAll, isConst := constBoolFilterResult(exec, numCols, filtNode); isConst {
		if !matchAll {
			return exec.idxOut[:0], true
		}
		exec.idxOut = growSlice(exec.idxOut, tbl.rows.count)
		for i := range tbl.rows.count {
			exec.idxOut[i] = uint32(i)
		}
		return exec.idxOut[:tbl.rows.count], true
	}
	if numCols == 0 && filtNode >= 0 {
		if numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
			return nil, false
		}
		b.colMap[0] = exec.wireCols[0]
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: filtNode, ValueNode: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	if !b.usesFloat && !b.usesStrKeys {
		var nulls [exprjit.MaxCols][]uint64
		idxs, cnt, err := exec.evalFilterIndicesWithArgs(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, nBitsets)
		if err != nil {
			return nil, false
		}
		return idxs[:cnt], true
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = tbl.rows.count
	in.ParamsI64 = exec.wireParams
	in.ParamsF64 = b.f64Params
	for s := range nBitsets {
		in.Bitsets[s], in.BitsetSlotsBits[s] = exec.wireBitsets[s][:], exec.wireBitsetBits[s]
	}
	for c := range numCols {
		buf, okD := tbl.rows.decodeInt64ColumnInto(b.colMap[c], exec.cols[c])
		if !okD {
			return nil, false
		}
		exec.cols[c], in.Cols[c] = buf, buf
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
	applyMemoryColRanges(&exec.wireProg, d, tbl.rows.first, tbl.rows.count, b.colMap[:numCols], &exec.wireColRanges)
	var res exprjit.EvalResult
	if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
		return nil, false
	}
	return exec.idxOut[:res.Count], true
}

func (d *memoryColumns) resolveDirectProjSlots(cols []sqlast.ResultColumn, buf []int) ([]int, bool, bool) {
	slots := buf[:0]
	if len(cols) > len(buf) {
		slots = make([]int, 0, len(cols))
	}
	hasComputed := false
	for i := range cols {
		if cols[i].Scalar != nil {
			if !isPureMemoryScalarProj(cols[i].Scalar) {
				return nil, false, false
			}
			hasComputed = true
			slots = append(slots, -1)
			continue
		}
		s := d.colSlot(cols[i].Path)
		if s < 0 {
			return nil, false, false
		}
		slots = append(slots, s)
	}
	return slots, hasComputed, true
}

func (d *memoryColumns) evalMemoryDirectProjections(
	tbl *tempTable, cols []sqlast.ResultColumn, slots []int, colOIDs []int32, args []any, exec *MemoryFastExecutor,
) (*memoryF64Scratch, bool) {
	width := len(slots)
	if exec == nil || width == 0 || width > memoryWireBinaryMaxCols || tbl.rows.count <= 0 {
		return nil, false
	}
	nRows := tbl.rows.count
	maxInputs := exprjit.MaxCols - width
	var decoded [exprjit.MaxCols]int
	for i := range maxInputs {
		decoded[i] = -1
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = nRows
	var ms *memoryF64Scratch
	var res exprjit.EvalResult
	for i, s := range slots {
		if s >= 0 {
			continue
		}
		b := d.newExprBuilder(args, tbl.rows.first, nRows, exec)
		ev, ok := b.lowerScalarVal(cols[i].Scalar, false)
		if !ok || b.numCols > maxInputs {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
		oid := colOIDs[i]
		if ev.isFloat {
			if oid != pgDirectOIDFloat8 {
				if ms != nil {
					memoryF64ScratchPool.Put(ms)
				}
				return nil, false
			}
		} else if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 && oid != pgDirectOIDJSON {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
		if b.numCols == 0 {
			if b.numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
				if ms != nil {
					memoryF64ScratchPool.Put(ms)
				}
				return nil, false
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
					if ms != nil {
						memoryF64ScratchPool.Put(ms)
					}
					return nil, false
				}
				exec.cols[width+c] = buf
				decoded[c] = phys
			}
			in.Cols[c] = exec.cols[width+c][:nRows]
		}
		if ev.isFloat {
			if ms == nil {
				ms = memoryF64ScratchPool.Get()
			}
			ms.outF64[i] = growSlice(ms.outF64[i], nRows)
			ms.colF64Mask |= uint32(1) << uint(i)
			in.OutI64 = nil
			in.OutF64 = ms.outF64[i]
		} else {
			exec.cols[i] = growSlice(exec.cols[i], nRows)
			in.OutF64 = nil
			in.OutI64 = exec.cols[i]
		}
		in.OutNulls = nil
		var msStr *memoryF64Scratch
		if b.usesStrKeys {
			msStr = memoryF64ScratchPool.Get()
			if !b.populateStrKeys(msStr, in) {
				memoryF64ScratchPool.Put(msStr)
				if ms != nil {
					memoryF64ScratchPool.Put(ms)
				}
				return nil, false
			}
		}
		res = exprjit.EvalResult{}
		applyMemoryColRanges(&exec.wireProg, d, tbl.rows.first, nRows, b.colMap[:b.numCols], &exec.wireColRanges)
		evalErr := exec.ensureJIT().Eval(&exec.wireProg, in, &res)
		if msStr != nil {
			memoryF64ScratchPool.Put(msStr)
		}
		if evalErr != nil {
			if ms != nil {
				memoryF64ScratchPool.Put(ms)
			}
			return nil, false
		}
	}
	return ms, true
}
