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
	if _, err := VerifyIR(p); err != nil {
		return nil, err
	}
	var outBuf [MaxOps]Node
	out, _ := optimizeCore(p, nil, false, outBuf[:0])
	nodes := make([]Node, len(out.Nodes))
	copy(nodes, out.Nodes)
	out.Nodes = nodes
	return &out, nil
}

// OptimizeInto runs Optimize into caller-provided node storage with 0 allocs warm.
func OptimizeInto(p *Program, dstNodes []Node) (Program, error) {
	if p == nil || len(p.Nodes) == 0 || len(p.Nodes) > MaxOps {
		return Program{}, ErrInvalidIR
	}
	if cap(dstNodes) < MaxOps {
		dstNodes = make([]Node, 0, MaxOps)
	}
	out, _ := optimizeCore(p, nil, false, dstNodes[:0])
	return out, nil
}

// PartialEval performs sound zone-map interval and nullability propagation
// over vp. Returns BlockSkip when the filter is provably false-or-null for
// every row, BlockAllMatch when the filter is provably true for every row
// (and removes the filter node), or BlockPartial with a simplified program.
func PartialEval(vp *VerifiedProgram, ranges []ColRange) (*Program, BlockStatus) {
	if vp == nil {
		return nil, BlockPartial
	}
	var outBuf [MaxOps]Node
	out, status := optimizeCore(&vp.Program, ranges, true, outBuf[:0])
	nodes := make([]Node, len(out.Nodes))
	copy(nodes, out.Nodes)
	out.Nodes = nodes
	return &out, status
}

// PartialEvalInto executes PartialEval using caller-owned node storage with 0 allocs warm.
func PartialEvalInto(vp *VerifiedProgram, ranges []ColRange, dstNodes []Node) (Program, BlockStatus) {
	if vp == nil {
		return Program{}, BlockPartial
	}
	if cap(dstNodes) < MaxOps {
		dstNodes = make([]Node, 0, MaxOps)
	}
	return optimizeCore(&vp.Program, ranges, true, dstNodes[:0])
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

func optimizeCore(p *Program, ranges []ColRange, useRanges bool, dstNodes []Node) (Program, BlockStatus) {
	// Float64, semi-join bitmap probe, prefix, hash, and special NULL-semantics ops
	// bypass integer-only algebraic rewrites cleanly (driven by opMeta.FPEligible).
	for i := range p.Nodes {
		op := p.Nodes[i].Op
		if op <= OpInvalid || op >= opMax || opMeta[op].FPEligible {
			out := *p
			out.Nodes = append(dstNodes[:0], p.Nodes...)
			return out, BlockPartial
		}
		switch op {
		case OpBitsetLookup, OpBitsetSlot, OpPrefixEq, OpPrefixLt, OpHashMix64, OpNullIf, OpIsDistinctFrom:
			out := *p
			out.Nodes = append(dstNodes[:0], p.Nodes...)
			return out, BlockPartial
		}
	}

	const cseSize = 256 // power of 2 >= 2 * MaxOps
	var (
		work       [MaxOps]Node
		workTypes  [MaxOps]ValueType
		remap      [MaxOps]int32
		isConst    [MaxOps]bool
		constVal   [MaxOps]int64
		nState     [MaxOps]nullState
		ivs        [MaxOps]ivRange
		alwaysFN   [MaxOps]bool // provably false or NULL on every row (sound for FilterNode -> BlockSkip)
		cseSlots   [cseSize]int32
		workLen    int
		live       [MaxOps]bool
		compactMap [MaxOps]int32
	)
	for i := range cseSlots {
		cseSlots[i] = -1
	}

	// Helpers to inspect canonicalized node index in work[].
	swapCmpOp := func(op Op) (Op, bool) {
		switch op {
		case OpEq, OpNe:
			return op, true
		case OpLt:
			return OpGt, true
		case OpLe:
			return OpGe, true
		case OpGt:
			return OpLt, true
		case OpGe:
			return OpLe, true
		}
		return OpInvalid, false
	}
	matchCmpConst := func(idx int32) (target int32, op Op, c int64, ok bool) {
		n := work[idx]
		switch n.Op {
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			if isConst[n.B] && nState[n.B] == nsNever {
				return n.A, n.Op, constVal[n.B], true
			}
			if isConst[n.A] && nState[n.A] == nsNever {
				if sw, okS := swapCmpOp(n.Op); okS {
					return n.B, sw, constVal[n.A], true
				}
			}
		}
		return -1, OpInvalid, 0, false
	}
	matchEqConst := func(idx int32) (target int32, c int64, ok bool) {
		n := work[idx]
		if n.Op == OpEq {
			if isConst[n.B] && nState[n.B] == nsNever {
				return n.A, constVal[n.B], true
			}
			if isConst[n.A] && nState[n.A] == nsNever {
				return n.B, constVal[n.A], true
			}
		}
		return -1, 0, false
	}
	matchInSet := func(idx int32) (target int32, base int64, mask uint64, ok bool) {
		if t, c, okEq := matchEqConst(idx); okEq {
			return t, c, 1, true
		}
		n := work[idx]
		if n.Op == OpInBitset64 && n.Mask != 0 {
			return n.A, n.Imm, n.Mask, true
		}
		return -1, 0, 0, false
	}
	mergeInSets := func(b1 int64, m1 uint64, b2 int64, m2 uint64) (base int64, mask uint64, ok bool) {
		if b1 > math.MaxInt64-63 || b2 > math.MaxInt64-63 {
			return 0, 0, false
		}
		min1 := b1 + int64(bits.TrailingZeros64(m1))
		max1 := b1 + int64(63-bits.LeadingZeros64(m1))
		min2 := b2 + int64(bits.TrailingZeros64(m2))
		max2 := b2 + int64(63-bits.LeadingZeros64(m2))
		lo := min(min1, min2)
		hi := max(max1, max2)
		// Ensure span fits in 64 bits with zero signed overflow/wraparound.
		if uint64(hi-lo) >= 64 || lo > math.MaxInt64-63 {
			return 0, 0, false
		}
		shift1 := uint(b1 + int64(bits.TrailingZeros64(m1)) - lo)
		norm1 := (m1 >> uint(bits.TrailingZeros64(m1))) << shift1
		shift2 := uint(b2 + int64(bits.TrailingZeros64(m2)) - lo)
		norm2 := (m2 >> uint(bits.TrailingZeros64(m2))) << shift2
		return lo, norm1 | norm2, true
	}

	insertWork := func(n Node, tp ValueType, ns nullState, iv ivRange, hasC bool, cVal int64, afn bool) int32 {
		if isCommutativeOp(n.Op) && n.B < n.A {
			n.A, n.B = n.B, n.A
		}
		// Hash-consed CSE lookup (exact node equality).
		h := hashNodeKey(n) & (cseSize - 1)
		for {
			slot := cseSlots[h]
			if slot < 0 {
				break
			}
			if work[slot] == n && workTypes[slot] == tp {
				return slot
			}
			h = (h + 1) & (cseSize - 1)
		}
		idx := int32(workLen)
		work[workLen] = n
		workTypes[workLen] = tp
		nState[workLen] = ns
		ivs[workLen] = iv
		isConst[workLen] = hasC
		constVal[workLen] = cVal
		alwaysFN[workLen] = afn
		workLen++
		cseSlots[h] = idx
		return idx
	}

	emitConst := func(v int64) int32 {
		return insertWork(ConstI64(v), TypeInt64, nsNever, ivRange{lo: v, hi: v}, true, v, v == 0)
	}
	emitBoolConst := func(v int64) int32 {
		// Keep a strict TypeBool node for FilterNode / boolean contexts.
		if v != 0 {
			c0 := emitConst(0)
			return insertWork(Binary(OpEq, c0, c0), TypeBool, nsNever, ivRange{lo: 1, hi: 1}, true, 1, false)
		}
		c0 := emitConst(0)
		c1 := emitConst(1)
		return insertWork(Binary(OpEq, c0, c1), TypeBool, nsNever, ivRange{lo: 0, hi: 0}, true, 0, true)
	}

	srcNodes := p.Nodes
	for i := range srcNodes {
		orig := srcNodes[i]
		n := orig
		if n.A >= 0 {
			n.A = remap[n.A]
		}
		if n.B >= 0 {
			n.B = remap[n.B]
		}
		if n.C >= 0 {
			n.C = remap[n.C]
		}

		var tp ValueType
		ns := nsMaybe
		iv := fullRange()
		hasC := false
		var cVal int64
		afn := false

		// Compute inferred type, nullability, interval, and fold/simplify.
		switch n.Op {
		case OpColRef:
			tp = TypeInt64
			if useRanges && int(n.Col) < len(ranges) {
				cr := ranges[n.Col]
				if cr.Min <= cr.Max {
					iv = ivRange{lo: cr.Min, hi: cr.Max}
					if cr.Min == cr.Max && !cr.HasNulls {
						remap[i] = emitConst(cr.Min)
						continue
					}
				}
				if !cr.HasNulls {
					ns = nsNever
				}
			}

		case OpConstI64:
			remap[i] = emitConst(n.Imm)
			continue

		case OpNeg:
			tp = TypeInt64
			ns = nState[n.A]
			iv = negRange(ivs[n.A])
			if isConst[n.A] && ns == nsNever {
				remap[i] = emitConst(-constVal[n.A])
				continue
			}
			if work[n.A].Op == OpNeg {
				remap[i] = work[n.A].A
				continue
			}

		case OpAbs:
			tp = TypeInt64
			ns = nState[n.A]
			aIV := ivs[n.A]
			if isConst[n.A] && ns == nsNever {
				v := constVal[n.A]
				if v < 0 {
					v = -v
				}
				remap[i] = emitConst(v)
				continue
			}
			if aIV.lo >= 0 {
				remap[i] = n.A
				continue
			}
			if aIV.hi <= 0 && aIV.lo > math.MinInt64 {
				iv = ivRange{lo: -aIV.hi, hi: -aIV.lo}
			} else if aIV.lo > math.MinInt64 {
				hi := aIV.hi
				if -aIV.lo > hi {
					hi = -aIV.lo
				}
				iv = ivRange{lo: 0, hi: hi}
			}

		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr, OpMin2, OpMax2:
			tp = TypeInt64
			nsA, nsB := nState[n.A], nState[n.B]
			if nsA == nsNever && nsB == nsNever {
				ns = nsNever
			}
			cA, vA := isConst[n.A] && nsA == nsNever, constVal[n.A]
			cB, vB := isConst[n.B] && nsB == nsNever, constVal[n.B]
			if cA && cB {
				if fv, ok := foldBinaryConst(n.Op, vA, vB); ok {
					remap[i] = emitConst(fv)
					continue
				}
			}
			// Algebraic identities (strictly 3VL-exact!).
			switch n.Op {
			case OpAdd:
				iv = addRange(ivs[n.A], ivs[n.B])
				if cB && vB == 0 {
					remap[i] = n.A
					continue
				}
				if cA && vA == 0 {
					remap[i] = n.B
					continue
				}
			case OpSub:
				iv = subRange(ivs[n.A], ivs[n.B])
				if cB && vB == 0 {
					remap[i] = n.A
					continue
				}
				if n.A == n.B && nsA == nsNever {
					remap[i] = emitConst(0)
					continue
				}
			case OpMul:
				iv = mulRange(ivs[n.A], ivs[n.B])
				if cB && vB == 1 {
					remap[i] = n.A
					continue
				}
				if cA && vA == 1 {
					remap[i] = n.B
					continue
				}
				if (cB && vB == 0 && nsA == nsNever) || (cA && vA == 0 && nsB == nsNever) {
					remap[i] = emitConst(0)
					continue
				}
				if cB && vB == -1 {
					remap[i] = insertWork(Unary(OpNeg, n.A), TypeInt64, nsA, negRange(ivs[n.A]), false, 0, false)
					continue
				}
				if cA && vA == -1 {
					remap[i] = insertWork(Unary(OpNeg, n.B), TypeInt64, nsB, negRange(ivs[n.B]), false, 0, false)
					continue
				}
				// Exact two's complement strength reduction: x * 2^k -> x << k.
				if cB {
					if sh, ok := isPow2I64(vB); ok {
						shC := emitConst(sh)
						n = Binary(OpShl, n.A, shC)
						iv = fullRange()
					}
				} else if cA {
					if sh, ok := isPow2I64(vA); ok {
						shC := emitConst(sh)
						n = Binary(OpShl, n.B, shC)
						iv = fullRange()
					}
				}
			case OpBitAnd:
				if n.A == n.B {
					remap[i] = n.A
					continue
				}
				if (cB && vB == 0 && nsA == nsNever) || (cA && vA == 0 && nsB == nsNever) {
					remap[i] = emitConst(0)
					continue
				}
				if cB && vB == -1 {
					remap[i] = n.A
					continue
				}
				if cA && vA == -1 {
					remap[i] = n.B
					continue
				}
			case OpBitOr:
				if n.A == n.B {
					remap[i] = n.A
					continue
				}
				if cB && vB == 0 {
					remap[i] = n.A
					continue
				}
				if cA && vA == 0 {
					remap[i] = n.B
					continue
				}
				if (cB && vB == -1 && nsA == nsNever) || (cA && vA == -1 && nsB == nsNever) {
					remap[i] = emitConst(-1)
					continue
				}
			case OpBitXor:
				if n.A == n.B && nsA == nsNever {
					remap[i] = emitConst(0)
					continue
				}
				if cB && vB == 0 {
					remap[i] = n.A
					continue
				}
				if cA && vA == 0 {
					remap[i] = n.B
					continue
				}
			case OpShl, OpShr:
				if cB && (uint64(vB)&63) == 0 {
					remap[i] = n.A
					continue
				}
			case OpMin2:
				if n.A == n.B {
					remap[i] = n.A
					continue
				}
				if ivs[n.A].hi <= ivs[n.B].lo && nsB == nsNever {
					remap[i] = n.A
					continue
				}
				if ivs[n.B].hi <= ivs[n.A].lo && nsA == nsNever {
					remap[i] = n.B
					continue
				}
				iv = ivRange{lo: min(ivs[n.A].lo, ivs[n.B].lo), hi: min(ivs[n.A].hi, ivs[n.B].hi)}
			case OpMax2:
				if n.A == n.B {
					remap[i] = n.A
					continue
				}
				if ivs[n.A].lo >= ivs[n.B].hi && nsB == nsNever {
					remap[i] = n.A
					continue
				}
				if ivs[n.B].lo >= ivs[n.A].hi && nsA == nsNever {
					remap[i] = n.B
					continue
				}
				iv = ivRange{lo: max(ivs[n.A].lo, ivs[n.B].lo), hi: max(ivs[n.A].hi, ivs[n.B].hi)}
			}

		case OpDivConst:
			tp = TypeInt64
			ns = nState[n.A]
			if isConst[n.A] && ns == nsNever {
				if n.Imm == -1 {
					remap[i] = emitConst(-constVal[n.A])
				} else {
					remap[i] = emitConst(constVal[n.A] / n.Imm)
				}
				continue
			}
			if n.Imm == 1 {
				remap[i] = n.A
				continue
			}
			if n.Imm == -1 {
				n = Unary(OpNeg, n.A)
				iv = negRange(ivs[n.A])
			} else if ivs[n.A].lo >= 0 && n.Imm > 0 && workLen+4 < MaxOps {
				if sh, ok := isPow2I64(n.Imm); ok {
					shC := emitConst(sh)
					n = Binary(OpShr, n.A, shC)
					iv = ivRange{lo: ivs[n.A].lo >> uint(sh), hi: ivs[n.A].hi >> uint(sh)}
				}
			}

		case OpModConst:
			tp = TypeInt64
			ns = nState[n.A]
			if isConst[n.A] && ns == nsNever {
				if n.Imm == -1 {
					remap[i] = emitConst(0)
				} else {
					remap[i] = emitConst(constVal[n.A] % n.Imm)
				}
				continue
			}
			if (n.Imm == 1 || n.Imm == -1) && ns == nsNever {
				remap[i] = emitConst(0)
				continue
			}
			if ivs[n.A].lo >= 0 && n.Imm > 0 && workLen+4 < MaxOps {
				if _, ok := isPow2I64(n.Imm); ok {
					maskC := emitConst(n.Imm - 1)
					n = Binary(OpBitAnd, n.A, maskC)
					iv = ivRange{lo: 0, hi: min(ivs[n.A].hi, n.Imm-1)}
				}
			}

		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			tp = TypeBool
			nsA, nsB := nState[n.A], nState[n.B]
			if nsA == nsNever && nsB == nsNever {
				ns = nsNever
			}
			cA, vA := isConst[n.A] && nsA == nsNever, constVal[n.A]
			cB, vB := isConst[n.B] && nsB == nsNever, constVal[n.B]
			if cA && cB {
				fv, _ := foldBinaryConst(n.Op, vA, vB)
				remap[i] = emitBoolConst(fv)
				continue
			}
			rA, rB := ivs[n.A], ivs[n.B]
			known := -1
			switch n.Op {
			case OpEq:
				if rA.hi < rB.lo || rB.hi < rA.lo {
					known = 0
				} else if rA.lo == rA.hi && rB.lo == rB.hi && rA.lo == rB.lo {
					known = 1
				}
			case OpNe:
				if rA.hi < rB.lo || rB.hi < rA.lo {
					known = 1
				} else if rA.lo == rA.hi && rB.lo == rB.hi && rA.lo == rB.lo {
					known = 0
				}
			case OpLt:
				if rA.hi < rB.lo {
					known = 1
				} else if rA.lo >= rB.hi {
					known = 0
				}
			case OpLe:
				if rA.hi <= rB.lo {
					known = 1
				} else if rA.lo > rB.hi {
					known = 0
				}
			case OpGt:
				if rA.lo > rB.hi {
					known = 1
				} else if rA.hi <= rB.lo {
					known = 0
				}
			case OpGe:
				if rA.lo >= rB.hi {
					known = 1
				} else if rA.hi < rB.lo {
					known = 0
				}
			}
			if known == 0 {
				if ns == nsNever {
					remap[i] = emitBoolConst(0)
					continue
				}
				afn = true
			} else if known == 1 && ns == nsNever {
				remap[i] = emitBoolConst(1)
				continue
			}
			iv = ivRange{lo: 0, hi: 1}

		case OpBetween:
			tp = TypeBool
			if nState[n.A] == nsNever && nState[n.B] == nsNever && nState[n.C] == nsNever {
				ns = nsNever
			}
			if isConst[n.A] && isConst[n.B] && isConst[n.C] && ns == nsNever {
				v := constVal[n.A]
				if v >= constVal[n.B] && v <= constVal[n.C] {
					remap[i] = emitBoolConst(1)
				} else {
					remap[i] = emitBoolConst(0)
				}
				continue
			}
			rA, rB, rC := ivs[n.A], ivs[n.B], ivs[n.C]
			if rA.hi < rB.lo || rA.lo > rC.hi || rB.lo > rC.hi {
				if ns == nsNever {
					remap[i] = emitBoolConst(0)
					continue
				}
				afn = true
			} else if rA.lo >= rB.hi && rA.hi <= rC.lo && ns == nsNever {
				remap[i] = emitBoolConst(1)
				continue
			}
			iv = ivRange{lo: 0, hi: 1}

		case OpInBitset64:
			tp = TypeBool
			ns = nState[n.A]
			if isConst[n.A] && ns == nsNever {
				d := uint64(constVal[n.A]) - uint64(n.Imm)
				if d < 64 && ((n.Mask>>d)&1) != 0 {
					remap[i] = emitBoolConst(1)
				} else {
					remap[i] = emitBoolConst(0)
				}
				continue
			}
			t, f := inSetRange(ivs[n.A], n.Imm, n.Mask)
			if f {
				if ns == nsNever {
					remap[i] = emitBoolConst(0)
					continue
				}
				afn = true
			} else if t && ns == nsNever {
				remap[i] = emitBoolConst(1)
				continue
			}
			iv = ivRange{lo: 0, hi: 1}

		case OpNot:
			tp = TypeBool
			ns = nState[n.A]
			if isConst[n.A] && ns == nsNever {
				remap[i] = emitBoolConst(constVal[n.A] ^ 1)
				continue
			}
			if work[n.A].Op == OpNot {
				remap[i] = work[n.A].A
				continue
			}
			if inv, ok := invertCmpOp(work[n.A].Op); ok {
				n = Binary(inv, work[n.A].A, work[n.A].B)
			}
			iv = ivRange{lo: 0, hi: 1}

		case OpAnd:
			tp = TypeBool
			nsA, nsB := nState[n.A], nState[n.B]
			cA, vA := isConst[n.A] && nsA == nsNever, constVal[n.A]
			cB, vB := isConst[n.B] && nsB == nsNever, constVal[n.B]
			if (cA && vA == 0) || (cB && vB == 0) {
				remap[i] = emitBoolConst(0)
				continue
			}
			if cA && vA != 0 {
				remap[i] = n.B
				continue
			}
			if cB && vB != 0 {
				remap[i] = n.A
				continue
			}
			if n.A == n.B {
				remap[i] = n.A
				continue
			}
			// 3VL-exact range-predicate folding on the same target node with non-NULL constants.
			if tA, opA, kA, okA := matchCmpConst(n.A); okA {
				if tB, opB, kB, okB := matchCmpConst(n.B); okB && tA == tB && workLen+5 < MaxOps {
					// Normalize lower bound (>= lo) and upper bound (<= hi).
					loOf := func(op Op, k int64) (int64, bool, bool) { // (lo, isLower, impossible)
						switch op {
						case OpGe:
							return k, true, false
						case OpGt:
							if k == math.MaxInt64 {
								return 0, true, true
							}
							return k + 1, true, false
						}
						return 0, false, false
					}
					hiOf := func(op Op, k int64) (int64, bool, bool) { // (hi, isUpper, impossible)
						switch op {
						case OpLe:
							return k, true, false
						case OpLt:
							if k == math.MinInt64 {
								return 0, true, true
							}
							return k - 1, true, false
						}
						return 0, false, false
					}
					if opA == OpEq {
						if fv, okF := foldBinaryConst(opB, kA, kB); okF {
							if fv != 0 {
								remap[i] = n.A
							} else if nState[tA] == nsNever {
								remap[i] = emitBoolConst(0)
							} else {
								afn = true
								remap[i] = insertWork(n, tp, ns, ivRange{lo: 0, hi: 1}, false, 0, true)
							}
							continue
						}
					}
					if opB == OpEq {
						if fv, okF := foldBinaryConst(opA, kB, kA); okF {
							if fv != 0 {
								remap[i] = n.B
							} else if nState[tA] == nsNever {
								remap[i] = emitBoolConst(0)
							} else {
								afn = true
								remap[i] = insertWork(n, tp, ns, ivRange{lo: 0, hi: 1}, false, 0, true)
							}
							continue
						}
					}
					loA, isLoA, impLoA := loOf(opA, kA)
					loB, isLoB, impLoB := loOf(opB, kB)
					hiA, isHiA, impHiA := hiOf(opA, kA)
					hiB, isHiB, impHiB := hiOf(opB, kB)
					if isLoA && isLoB {
						if impLoA || impLoB {
							if nState[tA] == nsNever {
								remap[i] = emitBoolConst(0)
								continue
							}
							afn = true
						} else if loA >= loB {
							remap[i] = n.A
							continue
						} else {
							remap[i] = n.B
							continue
						}
					} else if isHiA && isHiB {
						if impHiA || impHiB {
							if nState[tA] == nsNever {
								remap[i] = emitBoolConst(0)
								continue
							}
							afn = true
						} else if hiA <= hiB {
							remap[i] = n.A
							continue
						} else {
							remap[i] = n.B
							continue
						}
					} else if (isLoA && isHiB) || (isHiA && isLoB) {
						lo, hi, imp := loA, hiB, impLoA || impHiB
						if isHiA && isLoB {
							lo, hi, imp = loB, hiA, impLoB || impHiA
						}
						if imp || lo > hi {
							if nState[tA] == nsNever {
								remap[i] = emitBoolConst(0)
								continue
							}
							afn = true
						} else if lo == hi {
							cLo := emitConst(lo)
							remap[i] = insertWork(Binary(OpEq, tA, cLo), TypeBool, nState[tA], ivRange{lo: 0, hi: 1}, false, 0, false)
							continue
						} else {
							cLo := emitConst(lo)
							cHi := emitConst(hi)
							remap[i] = insertWork(Ternary(OpBetween, tA, cLo, cHi), TypeBool, nState[tA], ivRange{lo: 0, hi: 1}, false, 0, false)
							continue
						}
					}
				}
			}
			if nsA == nsNever && nsB == nsNever {
				ns = nsNever
			}
			afn = afn || alwaysFN[n.A] || alwaysFN[n.B]
			iv = ivRange{lo: 0, hi: 1}

		case OpOr:
			tp = TypeBool
			nsA, nsB := nState[n.A], nState[n.B]
			cA, vA := isConst[n.A] && nsA == nsNever, constVal[n.A]
			cB, vB := isConst[n.B] && nsB == nsNever, constVal[n.B]
			if (cA && vA != 0) || (cB && vB != 0) {
				remap[i] = emitBoolConst(1)
				continue
			}
			if cA && vA == 0 {
				remap[i] = n.B
				continue
			}
			if cB && vB == 0 {
				remap[i] = n.A
				continue
			}
			if n.A == n.B {
				remap[i] = n.A
				continue
			}
			// Collapse (x == c1 || x == c2) and (x IN S1 || x IN S2) into one branchless OpInBitset64!
			if tA, bA, mA, okA := matchInSet(n.A); okA {
				if tB, bB, mB, okB := matchInSet(n.B); okB && tA == tB {
					if base, mask, okM := mergeInSets(bA, mA, bB, mB); okM {
						if workLen+4 < MaxOps {
							t, f := inSetRange(ivs[tA], base, mask)
							afnMerged := f
							if f && nState[tA] == nsNever {
								remap[i] = emitBoolConst(0)
								continue
							}
							if t && nState[tA] == nsNever {
								remap[i] = emitBoolConst(1)
								continue
							}
							remap[i] = insertWork(InBitset64(tA, base, mask), TypeBool, nState[tA], ivRange{lo: 0, hi: 1}, false, 0, afnMerged)
							continue
						}
					}
				}
			}
			if nsA == nsNever && nsB == nsNever {
				ns = nsNever
			}
			afn = alwaysFN[n.A] && alwaysFN[n.B]
			iv = ivRange{lo: 0, hi: 1}

		case OpSelect:
			tp = workTypes[n.B]
			if isConst[n.A] && nState[n.A] == nsNever {
				if constVal[n.A] != 0 {
					remap[i] = n.B
				} else {
					remap[i] = n.C
				}
				continue
			}
			if n.B == n.C {
				remap[i] = n.B
				continue
			}
			if nState[n.B] == nsNever && nState[n.C] == nsNever {
				ns = nsNever
			}
			iv = ivRange{lo: min(ivs[n.B].lo, ivs[n.C].lo), hi: max(ivs[n.B].hi, ivs[n.C].hi)}

		case OpCoalesce:
			tp = workTypes[n.A]
			if nState[n.A] == nsNever {
				remap[i] = n.A
				continue
			}
			if n.A == n.B {
				remap[i] = n.A
				continue
			}
			if nState[n.B] == nsNever {
				ns = nsNever
			}
			iv = ivRange{lo: min(ivs[n.A].lo, ivs[n.B].lo), hi: max(ivs[n.A].hi, ivs[n.B].hi)}

		case OpIsNull:
			tp = TypeBool
			ns = nsNever
			if nState[n.A] == nsNever {
				remap[i] = emitBoolConst(0)
				continue
			}
			iv = ivRange{lo: 0, hi: 1}

		case OpIsNotNull:
			tp = TypeBool
			ns = nsNever
			if nState[n.A] == nsNever {
				remap[i] = emitBoolConst(1)
				continue
			}
			iv = ivRange{lo: 0, hi: 1}
		}

		// Guard against any synthetic expansion exceeding MaxOps (fallback cleanly to original node).
		if workLen+4 >= MaxOps {
			out := *p
			out.Nodes = append(dstNodes[:0], p.Nodes...)
			return out, BlockPartial
		}
		remap[i] = insertWork(n, tp, ns, iv, hasC, cVal, afn)
	}

	out := *p
	status := BlockPartial
	if p.FilterNode >= 0 {
		rf := remap[p.FilterNode]
		out.FilterNode = int(rf)
		if isConst[rf] && nState[rf] == nsNever {
			if constVal[rf] != 0 {
				out.FilterNode = -1
				status = BlockAllMatch
			} else {
				status = BlockSkip
			}
		} else if alwaysFN[rf] {
			status = BlockSkip
		}
	} else {
		status = BlockAllMatch
	}
	if p.ValueNode >= 0 {
		out.ValueNode = int(remap[p.ValueNode])
	}

	// Dead-code elimination (DCE): keep only nodes reachable from live roots.
	var mark func(idx int32)
	mark = func(idx int32) {
		if idx < 0 || live[idx] {
			return
		}
		live[idx] = true
		wn := work[idx]
		mark(wn.A)
		mark(wn.B)
		mark(wn.C)
	}
	if out.FilterNode >= 0 {
		mark(int32(out.FilterNode))
	}
	if out.ValueNode >= 0 && sinkMeta[out.Sink].NeedsValue {
		mark(int32(out.ValueNode))
	}

	// Ensure non-empty DAG even when SinkCount has no filter (keep 1 constant root).
	dst := dstNodes[:0]
	for i := range workLen {
		if !live[i] {
			continue
		}
		compactMap[i] = int32(len(dst))
		n := work[i]
		if n.A >= 0 {
			n.A = compactMap[n.A]
		}
		if n.B >= 0 {
			n.B = compactMap[n.B]
		}
		if n.C >= 0 {
			n.C = compactMap[n.C]
		}
		dst = append(dst, n)
	}
	if len(dst) == 0 {
		dst = append(dst, ConstI64(0))
	}
	if out.FilterNode >= 0 {
		out.FilterNode = int(compactMap[out.FilterNode])
	}
	if out.ValueNode >= 0 {
		out.ValueNode = int(compactMap[out.ValueNode])
	}
	out.Nodes = dst
	return out, status
}
