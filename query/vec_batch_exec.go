package query

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// VecMaxRegs bounds input + temporary int64 column registers inside VecBatchExec.
	VecMaxRegs = 12
)

// VecExprOp identifies one vectorized arithmetic operation over VecInt64Col registers.
type VecExprOp uint8

const (
	VecExprAdd VecExprOp = iota + 1
	VecExprSub
	VecExprMul
	VecExprDiv
)

// VecInt64Instr encodes one three-address vectorized arithmetic instruction:
// Regs[Dst] = Regs[A] <Op> Regs[B] (or Regs[A] <Op> Imm when UseImm is true).
type VecInt64Instr struct {
	Op     VecExprOp
	Dst    uint8
	A      uint8
	B      uint8
	UseImm bool
	Imm    int64
}

// VecInt64Pred encodes one vectorized comparison predicate: Regs[Reg] <Op> Thresh.
type VecInt64Pred struct {
	Reg    uint8
	Op     VecCmpOp
	Thresh int64
}

// LoadVecInt64FromBlock loads up to VecBatchSize rows starting at offset from
// a storeio.ColumnBlock into dst with zero heap allocations. Returns false if
// blk holds an unsupported non-integer encoding.
func LoadVecInt64FromBlock(dst *VecInt64Col, blk *storeio.ColumnBlock, offset, count int) bool {
	if dst == nil || blk == nil || offset < 0 || count < 0 || offset+count > blk.Count || count > VecBatchSize {
		return false
	}
	switch blk.Kind {
	case storeio.ColumnBlockMissing:
		dst.Len = count
		clear(dst.Valid[:])
		clear(dst.Vals[:count])
		return true
	case storeio.ColumnBlockInts:
		if len(blk.Ints) < offset+count {
			return false
		}
		dst.Len = count
		copy(dst.Vals[:count], blk.Ints[offset:offset+count])
		if len(blk.Nulls) == 0 {
			full := count >> 6
			for w := range full {
				dst.Valid[w] = ^uint64(0)
			}
			if rem := uint(count & 63); rem > 0 {
				dst.Valid[full] = (uint64(1) << rem) - 1
				full++
			}
			for w := full; w < VecMaskWords; w++ {
				dst.Valid[w] = 0
			}
			return true
		}
		clear(dst.Valid[:])
		for i := range count {
			r := offset + i
			if (blk.Nulls[r>>6] & (uint64(1) << uint(r&63))) == 0 {
				dst.Valid[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		return true
	default:
		return false
	}
}

// VecBatchExec is a reusable, strictly pointer-free (noscan) vectorized execution
// context bridging storeio.ColumnBlock batches directly into VecBatch NEON/AVX2
// kernels with 0 B/op, 0 allocs/op warm.
type VecBatchExec struct {
	Regs   [VecMaxRegs]VecInt64Col
	Imm    VecInt64Col
	Sel    VecSelection
	SelTmp VecSelection
	Agg    VecHashAgg
}

func (e *VecBatchExec) evalInstrs(instrs []VecInt64Instr, n int) bool {
	for i := range instrs {
		ins := &instrs[i]
		if int(ins.Dst) >= VecMaxRegs || int(ins.A) >= VecMaxRegs {
			return false
		}
		rhs := &e.Imm
		if ins.UseImm {
			e.Imm.Len = n
			for j := range n {
				e.Imm.Vals[j] = ins.Imm
			}
			full := n >> 6
			for w := range full {
				e.Imm.Valid[w] = ^uint64(0)
			}
			if rem := uint(n & 63); rem > 0 {
				e.Imm.Valid[full] = (uint64(1) << rem) - 1
				full++
			}
			for w := full; w < VecMaskWords; w++ {
				e.Imm.Valid[w] = 0
			}
		} else {
			if int(ins.B) >= VecMaxRegs {
				return false
			}
			rhs = &e.Regs[ins.B]
		}
		dst := &e.Regs[ins.Dst]
		lhs := &e.Regs[ins.A]
		switch ins.Op {
		case VecExprAdd:
			VecAddInt64(dst, lhs, rhs)
		case VecExprSub:
			VecSubInt64(dst, lhs, rhs)
		case VecExprMul:
			VecMulInt64(dst, lhs, rhs)
		case VecExprDiv:
			VecDivInt64(dst, lhs, rhs)
		default:
			return false
		}
	}
	return true
}

func (e *VecBatchExec) evalPreds(preds []VecInt64Pred, n int) (*VecSelection, bool) {
	if len(preds) == 0 {
		return nil, true
	}
	for i := range preds {
		p := &preds[i]
		if int(p.Reg) >= VecMaxRegs {
			return nil, false
		}
		if i == 0 {
			VecFilterInt64(&e.Regs[p.Reg], p.Op, p.Thresh, &e.Sel)
		} else {
			VecFilterInt64(&e.Regs[p.Reg], p.Op, p.Thresh, &e.SelTmp)
			e.Sel.And(&e.SelTmp)
		}
	}
	_ = n
	return &e.Sel, true
}

// EvalFilterSum evaluates a vectorized multi-column arithmetic expression and
// optional AND-conjunction of comparisons directly over storeio.ColumnBlock
// slices, returning (sum, nonNullMatchedCount, true) with 0 B/0 allocs warm.
// Returns ok=false on any unsupported block kind, out-of-range register, or
// mismatched column lengths so callers fail closed cleanly.
func (e *VecBatchExec) EvalFilterSum(
	blocks []storeio.ColumnBlock,
	instrs []VecInt64Instr,
	outReg uint8,
	preds []VecInt64Pred,
) (sum int64, count int, ok bool) {
	if e == nil || len(blocks) == 0 || len(blocks) > VecMaxRegs || int(outReg) >= VecMaxRegs {
		return 0, 0, false
	}
	rows := blocks[0].Count
	for i := 1; i < len(blocks); i++ {
		if blocks[i].Count != rows {
			return 0, 0, false
		}
	}
	for off := 0; off < rows; off += VecBatchSize {
		n := min(VecBatchSize, rows-off)
		for ci := range blocks {
			if !LoadVecInt64FromBlock(&e.Regs[ci], &blocks[ci], off, n) {
				return 0, 0, false
			}
		}
		if !e.evalInstrs(instrs, n) {
			return 0, 0, false
		}
		sel, pok := e.evalPreds(preds, n)
		if !pok {
			return 0, 0, false
		}
		bs, bc := VecSumInt64(&e.Regs[outReg], sel)
		sum += bs
		count += bc
	}
	return sum, count, true
}

// EvalFilterGroupBySum evaluates a vectorized multi-column arithmetic expression
// with optional AND predicates and accumulates GROUP BY blocks[keyCol] SUM(outReg)
// directly into e.Agg (pointer-free VecHashAgg, 0 B/0 allocs warm).
func (e *VecBatchExec) EvalFilterGroupBySum(
	blocks []storeio.ColumnBlock,
	keyCol uint8,
	instrs []VecInt64Instr,
	outReg uint8,
	preds []VecInt64Pred,
) bool {
	if e == nil || len(blocks) == 0 || len(blocks) > VecMaxRegs ||
		int(keyCol) >= len(blocks) || int(outReg) >= VecMaxRegs {
		return false
	}
	rows := blocks[0].Count
	for i := 1; i < len(blocks); i++ {
		if blocks[i].Count != rows {
			return false
		}
	}
	e.Agg.Reset()
	for off := 0; off < rows; off += VecBatchSize {
		n := min(VecBatchSize, rows-off)
		for ci := range blocks {
			if !LoadVecInt64FromBlock(&e.Regs[ci], &blocks[ci], off, n) {
				return false
			}
		}
		if !e.evalInstrs(instrs, n) {
			return false
		}
		sel, pok := e.evalPreds(preds, n)
		if !pok {
			return false
		}
		if !e.Agg.AddSum(&e.Regs[keyCol], &e.Regs[outReg], sel) {
			return false
		}
	}
	return true
}
