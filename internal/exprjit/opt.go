package exprjit

import (
	"math"
	"math/bits"
)

// ColRange supplies per-column min/max zone-map bounds and nullability metadata
// for sound abstract-interpretation partial evaluation.
type ColRange struct {
	Min      int64
	Max      int64
	HasNulls bool
}

// BlockStatus classifies the static outcome of evaluating a program's filter
// predicate against a block's zone-map ranges.
type BlockStatus uint8

const (
	// BlockPartial means some rows may match and some may be filtered out.
	BlockPartial BlockStatus = iota
	// BlockSkip proves zero rows can pass the filter (0 ns whole-block skip).
	BlockSkip
	// BlockAllMatch proves every row passes the filter (filter node removed).
	BlockAllMatch
)

type nullState uint8

const (
	nsMaybe nullState = iota
	nsNever
)

type ivRange struct {
	lo, hi int64
}

func fullRange() ivRange { return ivRange{lo: math.MinInt64, hi: math.MaxInt64} }

func addRange(a, b ivRange) ivRange {
	if (b.lo > 0 && a.lo > math.MaxInt64-b.lo) || (b.lo < 0 && a.lo < math.MinInt64-b.lo) {
		return fullRange()
	}
	if (b.hi > 0 && a.hi > math.MaxInt64-b.hi) || (b.hi < 0 && a.hi < math.MinInt64-b.hi) {
		return fullRange()
	}
	lo := a.lo + b.lo
	hi := a.hi + b.hi
	if lo > hi {
		return fullRange()
	}
	return ivRange{lo: lo, hi: hi}
}

func subRange(a, b ivRange) ivRange {
	if (b.hi < 0 && a.lo > math.MaxInt64+b.hi) || (b.hi > 0 && a.lo < math.MinInt64+b.hi) {
		return fullRange()
	}
	if (b.lo < 0 && a.hi > math.MaxInt64+b.lo) || (b.lo > 0 && a.hi < math.MinInt64+b.lo) {
		return fullRange()
	}
	lo := a.lo - b.hi
	hi := a.hi - b.lo
	if lo > hi {
		return fullRange()
	}
	return ivRange{lo: lo, hi: hi}
}

func negRange(a ivRange) ivRange {
	if a.lo == math.MinInt64 {
		return fullRange()
	}
	return ivRange{lo: -a.hi, hi: -a.lo}
}

func mulCheckedI64(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if a == -1 && b == math.MinInt64 || b == -1 && a == math.MinInt64 {
		return 0, false
	}
	p := a * b
	if p/a != b {
		return 0, false
	}
	return p, true
}

func mulRange(a, b ivRange) ivRange {
	p1, ok1 := mulCheckedI64(a.lo, b.lo)
	p2, ok2 := mulCheckedI64(a.lo, b.hi)
	p3, ok3 := mulCheckedI64(a.hi, b.lo)
	p4, ok4 := mulCheckedI64(a.hi, b.hi)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return fullRange()
	}
	return ivRange{lo: min(p1, p2, p3, p4), hi: max(p1, p2, p3, p4)}
}

func inSetRange(r ivRange, base int64, mask uint64) (alwaysTrue, alwaysFalse bool) {
	if mask == 0 {
		return false, true
	}
	// Reject modular wraparound across MaxInt64 -> MinInt64 conservatively.
	if base > math.MaxInt64-63 {
		return false, false
	}
	tz := int64(bits.TrailingZeros64(mask))
	lz := int64(bits.LeadingZeros64(mask))
	minHit := base + tz
	maxHit := base + (63 - lz)
	if r.hi < minHit || r.lo > maxHit {
		return false, true
	}
	if r.lo >= base && r.hi <= base+63 {
		width := uint(r.hi - r.lo + 1)
		var sub uint64
		if width == 64 {
			sub = ^uint64(0)
		} else {
			sub = ((uint64(1) << width) - 1) << uint(r.lo-base)
		}
		if (mask & sub) == 0 {
			return false, true
		}
		if (mask & sub) == sub {
			return true, false
		}
	}
	return false, false
}

func isCommutativeOp(op Op) bool {
	if op <= OpInvalid || op >= opMax {
		return false
	}
	return opMeta[op].Commutative
}

// swapCmpOp reverses the operands of an integer comparison. Equality and
// inequality are symmetric.
func swapCmpOp(op Op) Op {
	switch op {
	case OpLt:
		return OpGt
	case OpLe:
		return OpGe
	case OpGt:
		return OpLt
	case OpGe:
		return OpLe
	default:
		return op
	}
}

func invertCmpOp(op Op) (Op, bool) {
	switch op {
	case OpEq:
		return OpNe, true
	case OpNe:
		return OpEq, true
	case OpLt:
		return OpGe, true
	case OpLe:
		return OpGt, true
	case OpGt:
		return OpLe, true
	case OpGe:
		return OpLt, true
	}
	return OpInvalid, false
}

func isPow2I64(v int64) (int64, bool) {
	if v > 1 && (v&(v-1)) == 0 {
		return int64(bits.TrailingZeros64(uint64(v))), true
	}
	return 0, false
}

func foldBinaryConst(op Op, a, b int64) (int64, bool) {
	switch op {
	case OpAdd:
		return a + b, true
	case OpSub:
		return a - b, true
	case OpMul:
		return a * b, true
	case OpBitAnd:
		return a & b, true
	case OpBitOr:
		return a | b, true
	case OpBitXor:
		return a ^ b, true
	case OpShl:
		return a << (uint64(b) & 63), true
	case OpShr:
		return a >> (uint64(b) & 63), true
	case OpEq:
		if a == b {
			return 1, true
		}
		return 0, true
	case OpNe:
		if a != b {
			return 1, true
		}
		return 0, true
	case OpLt:
		if a < b {
			return 1, true
		}
		return 0, true
	case OpLe:
		if a <= b {
			return 1, true
		}
		return 0, true
	case OpGt:
		if a > b {
			return 1, true
		}
		return 0, true
	case OpGe:
		if a >= b {
			return 1, true
		}
		return 0, true
	case OpAnd:
		return a & b, true
	case OpOr:
		if a != 0 || b != 0 {
			return 1, true
		}
		return 0, true
	case OpMin2:
		if a <= b {
			return a, true
		}
		return b, true
	case OpMax2:
		if a >= b {
			return a, true
		}
		return b, true
	}
	return 0, false
}

// Optimize performs 3VL-exact constant folding, algebraic simplification,
// strength reduction, OpEq OR-chain -> OpInBitset64 collapsing, hash-consed
// CSE, and dead-code elimination without losing any SQL NULL semantics.
// Returns a newly allocated optimized copy of p.
func Optimize(p *Program) (*Program, error) {
	if err := p.verify(nil, true); err != nil {
		return nil, err
	}
	out, _ := p.optimizedCopy(nil)
	return out, nil
}

func (p *Program) optimizedCopy(ranges []ColRange) (*Program, BlockStatus) {
	var buf [MaxOps]Node
	out, status := p.optimizeCore(ranges, buf[:0])
	owned := out.clone()
	return &owned, status
}

// OptimizeInto runs Optimize into caller-provided node storage with 0 allocs warm.
func (p *Program) OptimizeInto(dstNodes []Node) (Program, error) {
	if p == nil || len(p.Nodes) == 0 || len(p.Nodes) > MaxOps {
		return Program{}, ErrInvalidIR
	}
	if cap(dstNodes) < MaxOps {
		dstNodes = make([]Node, 0, MaxOps)
	}
	out, _ := p.optimizeCore(nil, dstNodes[:0])
	return out, nil
}

// PartialEval performs sound zone-map interval and nullability propagation
// over vp. Returns BlockSkip when the filter is provably false-or-null for
// every row, BlockAllMatch when the filter is provably true for every row
// (and removes the filter node), or BlockPartial with a simplified program.
func (vp *VerifiedProgram) PartialEval(ranges []ColRange) (*Program, BlockStatus) {
	if vp == nil {
		return nil, BlockPartial
	}
	return vp.Program.optimizedCopy(ranges)
}

// PartialEvalInto executes PartialEval using caller-owned node storage with 0 allocs warm.
func PartialEvalInto(vp *VerifiedProgram, ranges []ColRange, dstNodes []Node) (Program, BlockStatus) {
	if vp == nil {
		return Program{}, BlockPartial
	}
	if cap(dstNodes) < MaxOps {
		dstNodes = make([]Node, 0, MaxOps)
	}
	return vp.Program.optimizeCore(ranges, dstNodes[:0])
}

func hashNodeKey(n Node) uint32 {
	h := uint64(n.Op)*0x9e3779b97f4a7c15 ^
		uint64(n.Col)*0x517cc1b727220a95 ^
		uint64(uint32(n.A))*0xbf58476d1ce4e5b9 ^
		uint64(uint32(n.B))*0x94d049bb133111eb ^
		uint64(uint32(n.C))*0xd6e8feb86659fd93 ^
		uint64(n.Imm)*0xa0761d6478bd642f ^
		n.Mask*0xe7037ed1a0b428db
	h ^= h >> 33
	return uint32(h)
}

const cseSize = 2 * MaxOps // power of two, at most half full

// The integer optimizer holds one canonical DAG and its inferred facts.
// Source and destination may share storage, so only compact writes to dst.
type optimizer struct {
	work      [MaxOps]Node
	workTypes [MaxOps]ValueType
	remap     [MaxOps]int32
	isConst   [MaxOps]bool
	constVal  [MaxOps]int64
	nState    [MaxOps]nullState
	ivs       [MaxOps]ivRange
	alwaysFN  [MaxOps]bool // provably false or NULL on every row (sound for FilterNode -> BlockSkip)
	cseSlots  [cseSize]int32
	workLen   int
	live      [MaxOps]bool
}

func (p *Program) optimizeCore(ranges []ColRange, dstNodes []Node) (Program, BlockStatus) {
	if !p.canOptimizeInts() {
		return p.copyInto(dstNodes), BlockPartial
	}
	var o optimizer
	for i := range o.cseSlots {
		o.cseSlots[i] = -1
	}
	for i, n := range p.Nodes {
		idx := o.fold(n.remapped(&o.remap), ranges)
		if idx < 0 { // Synthetic nodes would exceed the verifier's limit.
			return p.copyInto(dstNodes), BlockPartial
		}
		o.remap[i] = idx
	}
	out, status := o.roots(*p)
	return o.compact(out, dstNodes), status
}

func (p *Program) copyInto(dst []Node) Program {
	out := *p
	out.Nodes = append(dst[:0], p.Nodes...)
	return out
}

func (p *Program) canOptimizeInts() bool {
	// Float64, semi-join bitmap probe, prefix, hash, and special NULL-semantics ops
	// bypass integer-only algebraic rewrites cleanly (driven by opMeta.FPEligible).
	for i := range p.Nodes {
		op := p.Nodes[i].Op
		if op <= OpInvalid || op >= opMax || opMeta[op].FPEligible {
			return false
		}
		switch op {
		case OpBitsetLookup, OpBitsetSlot, OpPrefixEq, OpPrefixLt, OpHashMix64, OpNullIf, OpIsDistinctFrom:
			return false
		}
	}
	return true
}

func (n Node) remapped(indices *[MaxOps]int32) Node {
	if n.A >= 0 {
		n.A = indices[n.A]
	}
	if n.B >= 0 {
		n.B = indices[n.B]
	}
	if n.C >= 0 {
		n.C = indices[n.C]
	}
	return n
}

func (o *optimizer) insertWork(n Node, tp ValueType, ns nullState, iv ivRange, hasC bool, cVal int64, afn bool) int32 {
	if isCommutativeOp(n.Op) && n.B < n.A {
		n.A, n.B = n.B, n.A
	}
	// Hash-consed CSE lookup (exact node equality).
	h := hashNodeKey(n) & (cseSize - 1)
	for {
		slot := o.cseSlots[h]
		if slot < 0 {
			break
		}
		if o.work[slot] == n && o.workTypes[slot] == tp {
			return slot
		}
		h = (h + 1) & (cseSize - 1)
	}
	if o.workLen >= MaxOps {
		return -1
	}
	idx := int32(o.workLen)
	o.work[o.workLen] = n
	o.workTypes[o.workLen] = tp
	o.nState[o.workLen] = ns
	o.ivs[o.workLen] = iv
	o.isConst[o.workLen] = hasC
	o.constVal[o.workLen] = cVal
	o.alwaysFN[o.workLen] = afn
	o.workLen++
	o.cseSlots[h] = idx
	return idx
}

func (o *optimizer) emitConst(v int64) int32 {
	return o.insertWork(ConstI64(v), TypeInt64, nsNever, ivRange{lo: v, hi: v}, true, v, v == 0)
}

func (o *optimizer) emitBoolConst(v int64) int32 {
	// Keep a strict TypeBool node for FilterNode / boolean contexts.
	if v != 0 {
		c0 := o.emitConst(0)
		return o.insertWork(Binary(OpEq, c0, c0), TypeBool, nsNever, ivRange{lo: 1, hi: 1}, true, 1, false)
	}
	c0 := o.emitConst(0)
	c1 := o.emitConst(1)
	return o.insertWork(Binary(OpEq, c0, c1), TypeBool, nsNever, ivRange{lo: 0, hi: 0}, true, 0, true)
}

func (o *optimizer) keep(n Node, tp ValueType, ns nullState, iv ivRange, afn bool) int32 {
	// Reserve space for subsequent constant and range rewrites.
	if o.workLen+4 >= MaxOps {
		return -1
	}
	return o.insertWork(n, tp, ns, iv, false, 0, afn)
}

func (o *optimizer) roots(out Program) (Program, BlockStatus) {
	status := BlockPartial
	if out.FilterNode >= 0 {
		rf := o.remap[out.FilterNode]
		out.FilterNode = int(rf)
		if o.isConst[rf] && o.nState[rf] == nsNever {
			if o.constVal[rf] != 0 {
				out.FilterNode = -1
				status = BlockAllMatch
			} else {
				status = BlockSkip
			}
		} else if o.alwaysFN[rf] {
			status = BlockSkip
		}
	} else {
		status = BlockAllMatch
	}
	if out.ValueNode >= 0 {
		out.ValueNode = int(o.remap[out.ValueNode])
	}
	return out, status
}

func (o *optimizer) mark(idx int32) {
	if idx < 0 || o.live[idx] {
		return
	}
	o.live[idx] = true
	wn := o.work[idx]
	o.mark(wn.A)
	o.mark(wn.B)
	o.mark(wn.C)
}

func (o *optimizer) compact(out Program, dstNodes []Node) Program {
	// Dead-code elimination (DCE): keep only nodes reachable from live roots.
	if out.FilterNode >= 0 {
		o.mark(int32(out.FilterNode))
	}
	if out.ValueNode >= 0 && sinkMeta[out.Sink].NeedsValue {
		o.mark(int32(out.ValueNode))
	}

	var indices [MaxOps]int32
	dst := dstNodes[:0]
	for i := range o.workLen {
		if o.live[i] {
			indices[i] = int32(len(dst))
			dst = append(dst, o.work[i].remapped(&indices))
		}
	}
	if len(dst) == 0 {
		dst = append(dst, ConstI64(0))
	}
	if out.FilterNode >= 0 {
		out.FilterNode = int(indices[out.FilterNode])
	}
	if out.ValueNode >= 0 {
		out.ValueNode = int(indices[out.ValueNode])
	}
	out.Nodes = dst
	return out
}
