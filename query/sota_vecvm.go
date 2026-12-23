package query

import (
	"errors"
	"math"
)

const (
	// VecVMVectorLen is the L1d-resident register vector width (8 KiB per int64/float64 column).
	VecVMVectorLen = 1024
	// VecVMMaskWords is the number of uint64 words needed for a VecVMVectorLen bitmask.
	VecVMMaskWords = VecVMVectorLen / 64 // 16 words = 128 bytes
	// VecVMNumI64Regs is the number of int64 vector registers in VecVM.
	VecVMNumI64Regs = 4 // 4 * 8 KiB = 32 KiB
	// VecVMNumF64Regs is the number of float64 vector registers in VecVM.
	VecVMNumF64Regs = 2 // 2 * 8 KiB = 16 KiB
	// VecVMNumU32Regs is the number of uint32 (dictionary code) vector registers in VecVM.
	VecVMNumU32Regs = 2 // 2 * 4 KiB = 8 KiB
	// VecVMNumSelRegs is the number of selection vector registers in VecVM.
	VecVMNumSelRegs = 2 // 2 * 2 KiB = 4 KiB
	// VecVMNumMaskRegs is the number of bitmask registers in VecVM.
	VecVMNumMaskRegs = 2 // 2 * 128 B = 256 B
	// VecVMNumAccRegs is the number of scalar accumulator registers in VecVM.
	VecVMNumAccRegs = 4
	// VecVMMaxGroupCodes is the default L1-resident direct group-array cap for DictEqAndGroupSumU32.
	VecVMMaxGroupCodes = 4096
)

var (
	// ErrVecVMInvalidProgram indicates a malformed VecVM bytecode instruction or out-of-bounds register/column.
	ErrVecVMInvalidProgram = errors.New("query: invalid VecVM program")
	// ErrVecVMGroupDomainExceeded indicates a dictionary group code exceeded the configured group array capacity.
	ErrVecVMGroupDomainExceeded = errors.New("query: VecVM group code exceeds configured domain")
)

// VecOp identifies an instruction in the pointer-free VecVM bytecode stream.
type VecOp uint8

const (
	VecOpHalt VecOp = iota
	// VecOpScanI64 loads in.I64[Aux][offset:offset+n] into i64[Dst].
	VecOpScanI64
	// VecOpScanF64 loads in.F64[Aux][offset:offset+n] into f64[Dst].
	VecOpScanF64
	// VecOpScanDictU32 loads in.U32[Aux][offset:offset+n] into u32[Dst].
	VecOpScanDictU32
	// VecOpFilterCmpI64 compares i64[SrcA] (or in.I64[SrcA] with VecFlagDirectCol) against Imm.
	// Emits a compacted selection vector into sel[Dst] (or bitmask into mask[Dst] with VecFlagOutMask).
	VecOpFilterCmpI64
	// VecOpFilterCmpF64 compares f64[SrcA] (or in.F64[SrcA] with VecFlagDirectCol) against float64(Imm).
	VecOpFilterCmpF64
	// VecOpFilterDictEqU32 filters u32[SrcA] (or in.U32[SrcA] with VecFlagDirectCol) == uint32(Imm).
	VecOpFilterDictEqU32
	// VecOpArithMulAddI64 computes i64[Dst][i] = i64[SrcA][i]*Imm + Imm2 (or register forms via flags).
	VecOpArithMulAddI64
	// VecOpSumI64 sums i64[SrcA] (optionally filtered by sel[SrcB]) into acc[Dst].
	VecOpSumI64
	// VecOpFilterAndSumI64 fuses filter (SrcA <Cmp> Imm) and sum (Aux col or SrcB reg) into acc[Dst]
	// without materializing an intermediate selection vector.
	VecOpFilterAndSumI64
	// VecOpDictEqAndGroupSumU32 fuses optional dict equality filter (SrcA == uint32(Imm))
	// with direct L1 group-sum accumulation keyed by u32 group column (SrcB) over i64 value column (Aux).
	VecOpDictEqAndGroupSumU32
	// VecOpFilterAndTopKI64 fuses filter (SrcA <Cmp> Imm) with a fixed-capacity L1 heap (K = Aux)
	// over i64 value column (SrcB) without materializing an intermediate selection vector.
	VecOpFilterAndTopKI64
)

const (
	// VecFlagDirectCol reads source column slices directly from VecVMInput without copying into a register.
	VecFlagDirectCol uint8 = 1 << iota
	// VecFlagUseSel restricts execution to active rows in sel[SrcB] (or sel[Flags>>4] for multi-src ops).
	VecFlagUseSel
	// VecFlagOutMask writes a 1024-bit validity mask to mask[Dst] instead of compacting sel[Dst].
	VecFlagOutMask
	// VecFlagBinAdd makes VecOpArithMulAddI64 compute i64[SrcA]*Imm + i64[SrcB].
	VecFlagBinAdd
	// VecFlagNoFilter makes VecOpDictEqAndGroupSumU32 skip the equality predicate and group all rows.
	VecFlagNoFilter
	// VecFlagTopKMin makes VecOpFilterAndTopKI64 retain the K smallest values instead of K largest.
	VecFlagTopKMin
)

// VecInstr is a compact 24-byte pointer-free (noscan) bytecode instruction for VecVM.
type VecInstr struct {
	Op    VecOp
	Dst   uint8
	SrcA  uint8
	SrcB  uint8
	Cmp   VecCmpOp
	Flags uint8
	Aux   uint16
	Imm   int64
	Imm2  int64
}

// VecTopKEntry holds one retained value and its absolute row index from VecOpFilterAndTopKI64.
type VecTopKEntry struct {
	Val   int64
	RowID int64
}

// VecVMInput holds borrowed column slices for one or more 1024-row tiles.
// Null bitmaps use bit i == 1 to mark row i as NULL; nil means no NULLs.
type VecVMInput struct {
	I64      [][]int64
	I64Nulls [][]uint64
	F64      [][]float64
	F64Nulls [][]uint64
	U32      [][]uint32
	U32Nulls [][]uint64
}

// vecCompressOffsets8 maps every 8-bit mask to lane offsets (0..7) for branchless selection compaction.
var (
	vecCompressOffsets8 [256][8]uint16
	vecCompressCount8   [256]uint8
)

func init() {
	for m := 0; m < 256; m++ {
		k := 0
		for b := 0; b < 8; b++ {
			if m&(1<<uint(b)) != 0 {
				vecCompressOffsets8[m][k] = uint16(b)
				k++
			}
		}
		vecCompressCount8[m] = uint8(k)
	}
}

// VecVM is a reusable L1d-resident fused super-operator bytecode VM.
// After warming its group/top-K buffers, Run executes with 0 B/op, 0 allocs/op.
type VecVM struct {
	i64   [VecVMNumI64Regs][VecVMVectorLen]int64
	f64   [VecVMNumF64Regs][VecVMVectorLen]float64
	u32   [VecVMNumU32Regs][VecVMVectorLen]uint32
	sel   [VecVMNumSelRegs][VecVMVectorLen]uint16
	mask  [VecVMNumMaskRegs][VecVMMaskWords]uint64
	nulls [VecVMNumI64Regs][VecVMMaskWords]uint64

	selLen   [VecVMNumSelRegs]int
	accSum   [VecVMNumAccRegs]int64
	accCount [VecVMNumAccRegs]int64

	// Reusable L1-resident group aggregation buffers for VecOpDictEqAndGroupSumU32.
	groupSums    []int64
	groupCounts  []uint64
	groupMaxUsed int
	groupCap     int

	// Reusable pointer-free min/max heap for VecOpFilterAndTopKI64.
	topKHeap    []VecTopKEntry
	topKK       int
	topKIsMin   bool
	topKScratch [VecVMVectorLen]VecTopKEntry
}

// NewVecVM constructs a reusable VecVM with pre-sized group and top-K buffers.
func NewVecVM() *VecVM {
	vm := &VecVM{}
	vm.ConfigureGroupDomain(256)
	vm.topKHeap = make([]VecTopKEntry, 0, 64)
	return vm
}

// ConfigureGroupDomain ensures the direct group arrays can hold codes in [0, maxCodes).
func (vm *VecVM) ConfigureGroupDomain(maxCodes int) {
	if maxCodes <= 0 {
		return
	}
	if maxCodes <= vm.groupCap && len(vm.groupSums) >= maxCodes && len(vm.groupCounts) >= maxCodes {
		return
	}
	newSums := make([]int64, maxCodes)
	newCounts := make([]uint64, maxCodes)
	copy(newSums, vm.groupSums)
	copy(newCounts, vm.groupCounts)
	vm.groupSums = newSums
	vm.groupCounts = newCounts
	vm.groupCap = maxCodes
}

// Reset clears per-query accumulators, group arrays, and top-K heap while retaining
// all backing memory for zero-alloc reuse.
func (vm *VecVM) Reset() {
	vm.selLen = [VecVMNumSelRegs]int{}
	vm.accSum = [VecVMNumAccRegs]int64{}
	vm.accCount = [VecVMNumAccRegs]int64{}
	if vm.groupMaxUsed > 0 {
		n := vm.groupMaxUsed
		if n > len(vm.groupCounts) {
			n = len(vm.groupCounts)
		}
		clear(vm.groupCounts[:n])
		clear(vm.groupSums[:n])
		vm.groupMaxUsed = 0
	}
	vm.topKHeap = vm.topKHeap[:0]
	vm.topKK = 0
	vm.topKIsMin = false
}

// AccSum returns accumulator register idx's sum.
func (vm *VecVM) AccSum(idx int) int64 { return vm.accSum[idx] }

// AccCount returns accumulator register idx's matching row count.
func (vm *VecVM) AccCount(idx int) int64 { return vm.accCount[idx] }

// GroupSum returns the accumulated sum and count for dictionary group code.
func (vm *VecVM) GroupSum(code uint32) (sum int64, count uint64) {
	if int(code) >= len(vm.groupCounts) {
		return 0, 0
	}
	return vm.groupSums[code], vm.groupCounts[code]
}

// GroupDomainLen returns 1 + highest group code touched since the last Reset (0 if none).
func (vm *VecVM) GroupDomainLen() int { return vm.groupMaxUsed }

// TopKResults writes the retained top-K entries into dst in final sorted order
// (descending for max-top-K, ascending for min-top-K; ties broken by RowID ascending)
// without allocating.
func (vm *VecVM) TopKResults(dst []VecTopKEntry) []VecTopKEntry {
	n := len(vm.topKHeap)
	if n == 0 {
		return dst[:0]
	}
	tmp := vm.topKScratch[:n]
	if n > len(vm.topKScratch) {
		if cap(dst) >= n {
			tmp = dst[:n]
		} else {
			tmp = make([]VecTopKEntry, n)
		}
	}
	copy(tmp, vm.topKHeap)
	// Insertion/heap extract in final order (small K in L1).
	isMin := vm.topKIsMin
	out := dst[:0]
	if cap(out) < n {
		out = make([]VecTopKEntry, 0, n)
	}
	for i := 1; i < n; i++ {
		e := tmp[i]
		j := i - 1
		for j >= 0 && vecTopKOutBefore(e, tmp[j], isMin) {
			tmp[j+1] = tmp[j]
			j--
		}
		tmp[j+1] = e
	}
	return append(out, tmp...)
}

// vecTopKOutBefore defines output sort order:
//   - max-top-K (!isMin): higher Val first; equal Val -> lower RowID first.
//   - min-top-K (isMin):  lower Val first; equal Val -> lower RowID first.
func vecTopKOutBefore(a, b VecTopKEntry, isMin bool) bool {
	if a.Val != b.Val {
		if isMin {
			return a.Val < b.Val
		}
		return a.Val > b.Val
	}
	return a.RowID < b.RowID
}

// vecTopKWorse defines heap-root order (root is the WORST retained entry, easiest to evict).
func vecTopKWorse(a, b VecTopKEntry, isMin bool) bool {
	if a.Val != b.Val {
		if isMin {
			return a.Val > b.Val
		}
		return a.Val < b.Val
	}
	return a.RowID > b.RowID
}

func (vm *VecVM) ensureTopKCap(k int) {
	if cap(vm.topKHeap) < k {
		vm.topKHeap = make([]VecTopKEntry, 0, k)
	}
}

func (vm *VecVM) topKPush(val, rowID int64, k int, isMin bool) {
	h := vm.topKHeap
	e := VecTopKEntry{Val: val, RowID: rowID}
	if len(h) < k {
		h = append(h, e)
		vm.topKHeap = h
		// Sift up so worst entry stays at h[0].
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) >> 1
			if !vecTopKWorse(h[i], h[p], isMin) {
				break
			}
			h[i], h[p] = h[p], h[i]
			i = p
		}
		return
	}
	// Full heap: reject if new entry is worse than or equal to current worst root.
	if !vecTopKWorse(h[0], e, isMin) {
		return
	}
	h[0] = e
	// Sift down from root.
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && vecTopKWorse(h[r], h[l], isMin) {
			worst = r
		}
		if !vecTopKWorse(h[worst], h[i], isMin) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

// Run executes the pointer-free bytecode program over totalRows in L1d-resident
// tiles of VecVMVectorLen (1024) rows. Call Reset before starting a new query.
func (vm *VecVM) Run(prog []VecInstr, in *VecVMInput, totalRows int) error {
	if totalRows <= 0 {
		return nil
	}
	if err := validateVecProgram(prog, in); err != nil {
		return err
	}
	for offset := 0; offset < totalRows; offset += VecVMVectorLen {
		n := totalRows - offset
		if n > VecVMVectorLen {
			n = VecVMVectorLen
		}
		if err := vm.execTile(prog, in, offset, n); err != nil {
			return err
		}
	}
	return nil
}

func validateVecProgram(prog []VecInstr, in *VecVMInput) error {
	for _, ins := range prog {
		switch ins.Op {
		case VecOpHalt:
			return nil
		case VecOpScanI64:
			if int(ins.Dst) >= VecVMNumI64Regs || int(ins.Aux) >= len(in.I64) {
				return ErrVecVMInvalidProgram
			}
		case VecOpScanF64:
			if int(ins.Dst) >= VecVMNumF64Regs || int(ins.Aux) >= len(in.F64) {
				return ErrVecVMInvalidProgram
			}
		case VecOpScanDictU32:
			if int(ins.Dst) >= VecVMNumU32Regs || int(ins.Aux) >= len(in.U32) {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterCmpI64:
			if ins.Flags&VecFlagOutMask != 0 {
				if int(ins.Dst) >= VecVMNumMaskRegs {
					return ErrVecVMInvalidProgram
				}
			} else if int(ins.Dst) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagDirectCol != 0 {
				if int(ins.SrcA) >= len(in.I64) {
					return ErrVecVMInvalidProgram
				}
			} else if int(ins.SrcA) >= VecVMNumI64Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterCmpF64:
			if int(ins.Dst) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagDirectCol != 0 {
				if int(ins.SrcA) >= len(in.F64) {
					return ErrVecVMInvalidProgram
				}
			} else if int(ins.SrcA) >= VecVMNumF64Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterDictEqU32:
			if int(ins.Dst) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagDirectCol != 0 {
				if int(ins.SrcA) >= len(in.U32) {
					return ErrVecVMInvalidProgram
				}
			} else if int(ins.SrcA) >= VecVMNumU32Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
		case VecOpArithMulAddI64:
			if int(ins.Dst) >= VecVMNumI64Regs || int(ins.SrcA) >= VecVMNumI64Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagBinAdd != 0 && int(ins.SrcB) >= VecVMNumI64Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
		case VecOpSumI64:
			if int(ins.Dst) >= VecVMNumAccRegs || int(ins.SrcA) >= VecVMNumI64Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterAndSumI64:
			if int(ins.Dst) >= VecVMNumAccRegs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagDirectCol != 0 {
				if int(ins.SrcA) >= len(in.I64) || int(ins.Aux) >= len(in.I64) {
					return ErrVecVMInvalidProgram
				}
			} else if int(ins.SrcA) >= VecVMNumI64Regs || int(ins.Aux) >= VecVMNumI64Regs {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs {
				return ErrVecVMInvalidProgram
			}
		case VecOpDictEqAndGroupSumU32:
			if ins.Flags&VecFlagDirectCol != 0 {
				if ins.Flags&VecFlagNoFilter == 0 && int(ins.SrcA) >= len(in.U32) {
					return ErrVecVMInvalidProgram
				}
				if int(ins.SrcB) >= len(in.U32) || int(ins.Aux) >= len(in.I64) {
					return ErrVecVMInvalidProgram
				}
			} else {
				if ins.Flags&VecFlagNoFilter == 0 && int(ins.SrcA) >= VecVMNumU32Regs {
					return ErrVecVMInvalidProgram
				}
				if int(ins.SrcB) >= VecVMNumU32Regs || int(ins.Aux) >= VecVMNumI64Regs {
					return ErrVecVMInvalidProgram
				}
			}
		case VecOpFilterAndTopKI64:
			if ins.Aux == 0 {
				return ErrVecVMInvalidProgram
			}
			if ins.Flags&VecFlagDirectCol != 0 {
				if int(ins.SrcA) >= len(in.I64) || int(ins.SrcB) >= len(in.I64) {
					return ErrVecVMInvalidProgram
				}
			} else if int(ins.SrcA) >= VecVMNumI64Regs || int(ins.SrcB) >= VecVMNumI64Regs {
				return ErrVecVMInvalidProgram
			}
		default:
			return ErrVecVMInvalidProgram
		}
	}
	return nil
}

func vecNullSlice(nulls [][]uint64, colIdx int) []uint64 {
	if colIdx < len(nulls) {
		return nulls[colIdx]
	}
	return nil
}

func (vm *VecVM) execTile(prog []VecInstr, in *VecVMInput, offset, n int) error {
	for pc := 0; pc < len(prog); pc++ {
		ins := prog[pc]
		switch ins.Op {
		case VecOpHalt:
			return nil

		case VecOpScanI64:
			copy(vm.i64[ins.Dst][:n], in.I64[ins.Aux][offset:offset+n])

		case VecOpScanF64:
			copy(vm.f64[ins.Dst][:n], in.F64[ins.Aux][offset:offset+n])

		case VecOpScanDictU32:
			copy(vm.u32[ins.Dst][:n], in.U32[ins.Aux][offset:offset+n])

		case VecOpFilterCmpI64:
			var col []int64
			var colNulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				col = in.I64[ins.SrcA][offset : offset+n]
				colNulls = vecNullSlice(in.I64Nulls, int(ins.SrcA))
			} else {
				col = vm.i64[ins.SrcA][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			if ins.Flags&VecFlagOutMask != 0 {
				vecFilterCmpI64Mask(ins.Cmp, col, colNulls, offset, ins.Imm, &vm.mask[ins.Dst])
			} else {
				vm.selLen[ins.Dst] = vecFilterCmpI64Sel(ins.Cmp, col, colNulls, offset, ins.Imm, selIn, vm.sel[ins.Dst][:0])
			}

		case VecOpFilterCmpF64:
			var col []float64
			var colNulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				col = in.F64[ins.SrcA][offset : offset+n]
				colNulls = vecNullSlice(in.F64Nulls, int(ins.SrcA))
			} else {
				col = vm.f64[ins.SrcA][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			vm.selLen[ins.Dst] = vecFilterCmpF64Sel(ins.Cmp, col, colNulls, offset, math.Float64frombits(uint64(ins.Imm)), selIn, vm.sel[ins.Dst][:0])

		case VecOpFilterDictEqU32:
			var col []uint32
			var colNulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				col = in.U32[ins.SrcA][offset : offset+n]
				colNulls = vecNullSlice(in.U32Nulls, int(ins.SrcA))
			} else {
				col = vm.u32[ins.SrcA][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			vm.selLen[ins.Dst] = vecFilterDictEqU32Sel(col, colNulls, offset, uint32(ins.Imm), selIn, vm.sel[ins.Dst][:0])

		case VecOpArithMulAddI64:
			dst := vm.i64[ins.Dst][:n]
			srcA := vm.i64[ins.SrcA][:n]
			mul := ins.Imm
			if ins.Flags&VecFlagBinAdd != 0 {
				srcB := vm.i64[ins.SrcB][:n]
				vecArithMulAddBinI64(dst, srcA, srcB, mul)
			} else if ins.Flags&VecFlagUseSel != 0 {
				sel := vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
				add := ins.Imm2
				for _, r := range sel {
					dst[r] = srcA[r]*mul + add
				}
			} else {
				vecArithMulAddImmI64(dst, srcA, mul, ins.Imm2)
			}

		case VecOpSumI64:
			src := vm.i64[ins.SrcA][:n]
			var s, c int64
			if ins.Flags&VecFlagUseSel != 0 {
				sel := vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
				for _, r := range sel {
					s += src[r]
				}
				c = int64(len(sel))
			} else {
				s = vecSumInt64AllImpl(src)
				c = int64(n)
			}
			vm.accSum[ins.Dst] += s
			vm.accCount[ins.Dst] += c

		case VecOpFilterAndSumI64:
			var fcol, scol []int64
			var fnulls, snulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				fcol = in.I64[ins.SrcA][offset : offset+n]
				scol = in.I64[ins.Aux][offset : offset+n]
				fnulls = vecNullSlice(in.I64Nulls, int(ins.SrcA))
				snulls = vecNullSlice(in.I64Nulls, int(ins.Aux))
			} else {
				fcol = vm.i64[ins.SrcA][:n]
				scol = vm.i64[ins.Aux][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			s, c := vecFilterAndSumI64(ins.Cmp, fcol, scol, fnulls, snulls, offset, ins.Imm, selIn)
			vm.accSum[ins.Dst] += s
			vm.accCount[ins.Dst] += c

		case VecOpDictEqAndGroupSumU32:
			var dcol, gcol []uint32
			var vcol []int64
			var dnulls, gnulls, vnulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				if ins.Flags&VecFlagNoFilter == 0 {
					dcol = in.U32[ins.SrcA][offset : offset+n]
					dnulls = vecNullSlice(in.U32Nulls, int(ins.SrcA))
				}
				gcol = in.U32[ins.SrcB][offset : offset+n]
				gnulls = vecNullSlice(in.U32Nulls, int(ins.SrcB))
				vcol = in.I64[ins.Aux][offset : offset+n]
				vnulls = vecNullSlice(in.I64Nulls, int(ins.Aux))
			} else {
				if ins.Flags&VecFlagNoFilter == 0 {
					dcol = vm.u32[ins.SrcA][:n]
				}
				gcol = vm.u32[ins.SrcB][:n]
				vcol = vm.i64[ins.Aux][:n]
			}
			noFilter := ins.Flags&VecFlagNoFilter != 0
			maxUsed, err := vecDictEqAndGroupSumU32(
				dcol, gcol, vcol, dnulls, gnulls, vnulls, offset,
				uint32(ins.Imm), noFilter, vm.groupSums, vm.groupCounts, vm.groupMaxUsed,
			)
			if err != nil {
				return err
			}
			vm.groupMaxUsed = maxUsed

		case VecOpFilterAndTopKI64:
			var fcol, vcol []int64
			var fnulls, vnulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				fcol = in.I64[ins.SrcA][offset : offset+n]
				vcol = in.I64[ins.SrcB][offset : offset+n]
				fnulls = vecNullSlice(in.I64Nulls, int(ins.SrcA))
				vnulls = vecNullSlice(in.I64Nulls, int(ins.SrcB))
			} else {
				fcol = vm.i64[ins.SrcA][:n]
				vcol = vm.i64[ins.SrcB][:n]
			}
			k := int(ins.Aux)
			isMin := ins.Flags&VecFlagTopKMin != 0
			vm.topKK = k
			vm.topKIsMin = isMin
			vm.ensureTopKCap(k)
			vm.execFilterAndTopKI64(ins.Cmp, fcol, vcol, fnulls, vnulls, offset, ins.Imm, k, isMin)

		default:
			return ErrVecVMInvalidProgram
		}
	}
	return nil
}

func vecIsNull(nulls []uint64, absRow int) bool {
	return nulls != nil && (nulls[absRow>>6]>>(uint(absRow)&63))&1 != 0
}

func vecCmpI64(op VecCmpOp, a, b int64) bool {
	switch op {
	case VecCmpEQ:
		return a == b
	case VecCmpNE:
		return a != b
	case VecCmpLT:
		return a < b
	case VecCmpLE:
		return a <= b
	case VecCmpGT:
		return a > b
	case VecCmpGE:
		return a >= b
	default:
		return false
	}
}

func vecCmpF64(op VecCmpOp, a, b float64) bool {
	switch op {
	case VecCmpEQ:
		return a == b
	case VecCmpNE:
		return a != b
	case VecCmpLT:
		return a < b
	case VecCmpLE:
		return a <= b
	case VecCmpGT:
		return a > b
	case VecCmpGE:
		return a >= b
	default:
		return false
	}
}

func vecBoolU64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func vecBoolI64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// vecFilterCmpI64Mask writes a 1024-bit predicate mask, reusing the dispatched
// NEON/AVX2 kernels from vec_batch.go for GT/EQ/LT on non-null columns.
func vecFilterCmpI64Mask(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, dst *[VecVMMaskWords]uint64) {
	if nulls == nil {
		switch op {
		case VecCmpGT:
			clear(dst[:])
			vecFilterInt64GTImpl(col, target, dst)
			return
		case VecCmpEQ:
			clear(dst[:])
			vecFilterInt64EQImpl(col, target, dst)
			return
		case VecCmpLT:
			clear(dst[:])
			vecFilterInt64LTImpl(col, target, dst)
			return
		}
	}
	n := len(col)
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		base := w << 6
		end := base + 64
		if end > n {
			end = n
		}
		var bits uint64
		if nulls == nil {
			for i := base; i < end; i++ {
				if vecCmpI64(op, col[i], target) {
					bits |= uint64(1) << uint(i-base)
				}
			}
		} else {
			for i := base; i < end; i++ {
				if !vecIsNull(nulls, offset+i) && vecCmpI64(op, col[i], target) {
					bits |= uint64(1) << uint(i-base)
				}
			}
		}
		dst[w] = bits
	}
	for w := words; w < VecVMMaskWords; w++ {
		dst[w] = 0
	}
}

func vecFilterCmpI64Sel(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	if selIn != nil {
		k := 0
		if nulls == nil {
			switch op {
			case VecCmpGT:
				for _, r := range selIn {
					if col[r] > target {
						out[k] = r
						k++
					}
				}
			case VecCmpGE:
				for _, r := range selIn {
					if col[r] >= target {
						out[k] = r
						k++
					}
				}
			case VecCmpLT:
				for _, r := range selIn {
					if col[r] < target {
						out[k] = r
						k++
					}
				}
			case VecCmpLE:
				for _, r := range selIn {
					if col[r] <= target {
						out[k] = r
						k++
					}
				}
			case VecCmpEQ:
				for _, r := range selIn {
					if col[r] == target {
						out[k] = r
						k++
					}
				}
			case VecCmpNE:
				for _, r := range selIn {
					if col[r] != target {
						out[k] = r
						k++
					}
				}
			}
		} else {
			for _, r := range selIn {
				if !vecIsNull(nulls, offset+int(r)) && vecCmpI64(op, col[r], target) {
					out[k] = r
					k++
				}
			}
		}
		return k
	}

	k := 0
	if nulls == nil {
		// 8-lane branchless SWAR compaction via L1 lookup table.
		i := 0
		switch op {
		case VecCmpGT:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] > target) |
					(vecBoolU64(col[i+1] > target) << 1) |
					(vecBoolU64(col[i+2] > target) << 2) |
					(vecBoolU64(col[i+3] > target) << 3) |
					(vecBoolU64(col[i+4] > target) << 4) |
					(vecBoolU64(col[i+5] > target) << 5) |
					(vecBoolU64(col[i+6] > target) << 6) |
					(vecBoolU64(col[i+7] > target) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					out[k+j] = base + off[j]
				}
				k += cnt
			}
		case VecCmpGE:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] >= target) |
					(vecBoolU64(col[i+1] >= target) << 1) |
					(vecBoolU64(col[i+2] >= target) << 2) |
					(vecBoolU64(col[i+3] >= target) << 3) |
					(vecBoolU64(col[i+4] >= target) << 4) |
					(vecBoolU64(col[i+5] >= target) << 5) |
					(vecBoolU64(col[i+6] >= target) << 6) |
					(vecBoolU64(col[i+7] >= target) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					out[k+j] = base + off[j]
				}
				k += cnt
			}
		case VecCmpLT:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] < target) |
					(vecBoolU64(col[i+1] < target) << 1) |
					(vecBoolU64(col[i+2] < target) << 2) |
					(vecBoolU64(col[i+3] < target) << 3) |
					(vecBoolU64(col[i+4] < target) << 4) |
					(vecBoolU64(col[i+5] < target) << 5) |
					(vecBoolU64(col[i+6] < target) << 6) |
					(vecBoolU64(col[i+7] < target) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					out[k+j] = base + off[j]
				}
				k += cnt
			}
		case VecCmpLE:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] <= target) |
					(vecBoolU64(col[i+1] <= target) << 1) |
					(vecBoolU64(col[i+2] <= target) << 2) |
					(vecBoolU64(col[i+3] <= target) << 3) |
					(vecBoolU64(col[i+4] <= target) << 4) |
					(vecBoolU64(col[i+5] <= target) << 5) |
					(vecBoolU64(col[i+6] <= target) << 6) |
					(vecBoolU64(col[i+7] <= target) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					out[k+j] = base + off[j]
				}
				k += cnt
			}
		case VecCmpEQ:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] == target) |
					(vecBoolU64(col[i+1] == target) << 1) |
					(vecBoolU64(col[i+2] == target) << 2) |
					(vecBoolU64(col[i+3] == target) << 3) |
					(vecBoolU64(col[i+4] == target) << 4) |
					(vecBoolU64(col[i+5] == target) << 5) |
					(vecBoolU64(col[i+6] == target) << 6) |
					(vecBoolU64(col[i+7] == target) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					out[k+j] = base + off[j]
				}
				k += cnt
			}
		case VecCmpNE:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] != target) |
					(vecBoolU64(col[i+1] != target) << 1) |
					(vecBoolU64(col[i+2] != target) << 2) |
					(vecBoolU64(col[i+3] != target) << 3) |
					(vecBoolU64(col[i+4] != target) << 4) |
					(vecBoolU64(col[i+5] != target) << 5) |
					(vecBoolU64(col[i+6] != target) << 6) |
					(vecBoolU64(col[i+7] != target) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					out[k+j] = base + off[j]
				}
				k += cnt
			}
		}
		for ; i < n; i++ {
			if vecCmpI64(op, col[i], target) {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}

	for i := 0; i < n; i++ {
		if !vecIsNull(nulls, offset+i) && vecCmpI64(op, col[i], target) {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecFilterCmpF64Sel(op VecCmpOp, col []float64, nulls []uint64, offset int, target float64, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		for _, r := range selIn {
			if (nulls == nil || !vecIsNull(nulls, offset+int(r))) && vecCmpF64(op, col[r], target) {
				out[k] = r
				k++
			}
		}
		return k
	}
	for i := 0; i < n; i++ {
		if (nulls == nil || !vecIsNull(nulls, offset+i)) && vecCmpF64(op, col[i], target) {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecFilterDictEqU32Sel(col []uint32, nulls []uint64, offset int, target uint32, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		for _, r := range selIn {
			if (nulls == nil || !vecIsNull(nulls, offset+int(r))) && col[r] == target {
				out[k] = r
				k++
			}
		}
		return k
	}
	if nulls == nil {
		i := 0
		for ; i+8 <= n; i += 8 {
			m := vecBoolU64(col[i] == target) |
				(vecBoolU64(col[i+1] == target) << 1) |
				(vecBoolU64(col[i+2] == target) << 2) |
				(vecBoolU64(col[i+3] == target) << 3) |
				(vecBoolU64(col[i+4] == target) << 4) |
				(vecBoolU64(col[i+5] == target) << 5) |
				(vecBoolU64(col[i+6] == target) << 6) |
				(vecBoolU64(col[i+7] == target) << 7)
			if m == 0 {
				continue
			}
			off := &vecCompressOffsets8[m]
			base := uint16(i)
			cnt := int(vecCompressCount8[m])
			for j := 0; j < cnt; j++ {
				out[k+j] = base + off[j]
			}
			k += cnt
		}
		for ; i < n; i++ {
			if col[i] == target {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}
	for i := 0; i < n; i++ {
		if !vecIsNull(nulls, offset+i) && col[i] == target {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecArithMulAddImmI64(dst, src []int64, mul, add int64) {
	n := len(src)
	i := 0
	for ; i+8 <= n; i += 8 {
		dst[i] = src[i]*mul + add
		dst[i+1] = src[i+1]*mul + add
		dst[i+2] = src[i+2]*mul + add
		dst[i+3] = src[i+3]*mul + add
		dst[i+4] = src[i+4]*mul + add
		dst[i+5] = src[i+5]*mul + add
		dst[i+6] = src[i+6]*mul + add
		dst[i+7] = src[i+7]*mul + add
	}
	for ; i < n; i++ {
		dst[i] = src[i]*mul + add
	}
}

func vecArithMulAddBinI64(dst, srcA, srcB []int64, mul int64) {
	n := len(srcA)
	i := 0
	for ; i+8 <= n; i += 8 {
		dst[i] = srcA[i]*mul + srcB[i]
		dst[i+1] = srcA[i+1]*mul + srcB[i+1]
		dst[i+2] = srcA[i+2]*mul + srcB[i+2]
		dst[i+3] = srcA[i+3]*mul + srcB[i+3]
		dst[i+4] = srcA[i+4]*mul + srcB[i+4]
		dst[i+5] = srcA[i+5]*mul + srcB[i+5]
		dst[i+6] = srcA[i+6]*mul + srcB[i+6]
		dst[i+7] = srcA[i+7]*mul + srcB[i+7]
	}
	for ; i < n; i++ {
		dst[i] = srcA[i]*mul + srcB[i]
	}
}

// vecFilterAndSumI64 fuses predicate evaluation and summation with branchless
// 4-way unrolled accumulation (no intermediate selection vector, no branch mispredicts).
func vecFilterAndSumI64(op VecCmpOp, fcol, scol []int64, fnulls, snulls []uint64, offset int, target int64, selIn []uint16) (sum, count int64) {
	n := len(fcol)
	if len(scol) < n {
		n = len(scol)
	}
	if selIn != nil {
		for _, r := range selIn {
			ri := int(r)
			if (fnulls != nil && vecIsNull(fnulls, offset+ri)) || (snulls != nil && vecIsNull(snulls, offset+ri)) {
				continue
			}
			if vecCmpI64(op, fcol[ri], target) {
				sum += scol[ri]
				count++
			}
		}
		return sum, count
	}
	if fnulls == nil && snulls == nil {
		var s0, s1, s2, s3 int64
		var c0, c1, c2, c3 int64
		i := 0
		switch op {
		case VecCmpGT:
			for ; i+4 <= n; i += 4 {
				m0 := vecBoolI64(fcol[i] > target)
				m1 := vecBoolI64(fcol[i+1] > target)
				m2 := vecBoolI64(fcol[i+2] > target)
				m3 := vecBoolI64(fcol[i+3] > target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpGE:
			for ; i+4 <= n; i += 4 {
				m0 := vecBoolI64(fcol[i] >= target)
				m1 := vecBoolI64(fcol[i+1] >= target)
				m2 := vecBoolI64(fcol[i+2] >= target)
				m3 := vecBoolI64(fcol[i+3] >= target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpLT:
			for ; i+4 <= n; i += 4 {
				m0 := vecBoolI64(fcol[i] < target)
				m1 := vecBoolI64(fcol[i+1] < target)
				m2 := vecBoolI64(fcol[i+2] < target)
				m3 := vecBoolI64(fcol[i+3] < target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpLE:
			for ; i+4 <= n; i += 4 {
				m0 := vecBoolI64(fcol[i] <= target)
				m1 := vecBoolI64(fcol[i+1] <= target)
				m2 := vecBoolI64(fcol[i+2] <= target)
				m3 := vecBoolI64(fcol[i+3] <= target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpEQ:
			for ; i+4 <= n; i += 4 {
				m0 := vecBoolI64(fcol[i] == target)
				m1 := vecBoolI64(fcol[i+1] == target)
				m2 := vecBoolI64(fcol[i+2] == target)
				m3 := vecBoolI64(fcol[i+3] == target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpNE:
			for ; i+4 <= n; i += 4 {
				m0 := vecBoolI64(fcol[i] != target)
				m1 := vecBoolI64(fcol[i+1] != target)
				m2 := vecBoolI64(fcol[i+2] != target)
				m3 := vecBoolI64(fcol[i+3] != target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		}
		sum = s0 + s1 + s2 + s3
		count = c0 + c1 + c2 + c3
		for ; i < n; i++ {
			m := vecBoolI64(vecCmpI64(op, fcol[i], target))
			sum += scol[i] & -m
			count += m
		}
		return sum, count
	}
	for i := 0; i < n; i++ {
		if (fnulls != nil && vecIsNull(fnulls, offset+i)) || (snulls != nil && vecIsNull(snulls, offset+i)) {
			continue
		}
		if vecCmpI64(op, fcol[i], target) {
			sum += scol[i]
			count++
		}
	}
	return sum, count
}

func vecDictEqAndGroupSumU32(
	dcol, gcol []uint32,
	vcol []int64,
	dnulls, gnulls, vnulls []uint64,
	offset int,
	target uint32,
	noFilter bool,
	groupSums []int64,
	groupCounts []uint64,
	maxUsed int,
) (int, error) {
	n := len(gcol)
	gcap := uint32(len(groupCounts))
	if noFilter && gnulls == nil && vnulls == nil {
		var maxCode uint32
		if maxUsed > 0 {
			maxCode = uint32(maxUsed - 1)
		}
		for i := 0; i < n; i++ {
			g := gcol[i]
			if g >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			if g > maxCode {
				maxCode = g
			}
			groupSums[g] += vcol[i]
			groupCounts[g]++
		}
		if n > 0 && int(maxCode)+1 > maxUsed {
			maxUsed = int(maxCode) + 1
		}
		return maxUsed, nil
	}
	if !noFilter && dnulls == nil && gnulls == nil && vnulls == nil {
		var maxCode uint32
		if maxUsed > 0 {
			maxCode = uint32(maxUsed - 1)
		}
		hasAny := maxUsed > 0
		i := 0
		for ; i+8 <= n; i += 8 {
			m := vecBoolU64(dcol[i] == target) |
				(vecBoolU64(dcol[i+1] == target) << 1) |
				(vecBoolU64(dcol[i+2] == target) << 2) |
				(vecBoolU64(dcol[i+3] == target) << 3) |
				(vecBoolU64(dcol[i+4] == target) << 4) |
				(vecBoolU64(dcol[i+5] == target) << 5) |
				(vecBoolU64(dcol[i+6] == target) << 6) |
				(vecBoolU64(dcol[i+7] == target) << 7)
			if m == 0 {
				continue
			}
			off := &vecCompressOffsets8[m]
			cnt := int(vecCompressCount8[m])
			for j := 0; j < cnt; j++ {
				ri := i + int(off[j])
				g := gcol[ri]
				if g >= gcap {
					return maxUsed, ErrVecVMGroupDomainExceeded
				}
				if g > maxCode {
					maxCode = g
				}
				hasAny = true
				groupSums[g] += vcol[ri]
				groupCounts[g]++
			}
		}
		for ; i < n; i++ {
			if dcol[i] != target {
				continue
			}
			g := gcol[i]
			if g >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			if g > maxCode {
				maxCode = g
			}
			hasAny = true
			groupSums[g] += vcol[i]
			groupCounts[g]++
		}
		if hasAny && int(maxCode)+1 > maxUsed {
			maxUsed = int(maxCode) + 1
		}
		return maxUsed, nil
	}
	for i := 0; i < n; i++ {
		if !noFilter {
			if (dnulls != nil && vecIsNull(dnulls, offset+i)) || dcol[i] != target {
				continue
			}
		}
		if (gnulls != nil && vecIsNull(gnulls, offset+i)) || (vnulls != nil && vecIsNull(vnulls, offset+i)) {
			continue
		}
		g := gcol[i]
		if g >= gcap {
			return maxUsed, ErrVecVMGroupDomainExceeded
		}
		if int(g)+1 > maxUsed {
			maxUsed = int(g) + 1
		}
		groupSums[g] += vcol[i]
		groupCounts[g]++
	}
	return maxUsed, nil
}

func (vm *VecVM) execFilterAndTopKI64(op VecCmpOp, fcol, vcol []int64, fnulls, vnulls []uint64, offset int, target int64, k int, isMin bool) {
	n := len(fcol)
	if len(vcol) < n {
		n = len(vcol)
	}
	if fnulls == nil && vnulls == nil {
		// Fast path when heap is already full: cache root threshold in registers.
		switch op {
		case VecCmpGT:
			for i := 0; i < n; i++ {
				if fcol[i] > target {
					v := vcol[i]
					if len(vm.topKHeap) == k {
						root := vm.topKHeap[0].Val
						if (!isMin && v < root) || (isMin && v > root) {
							continue
						}
					}
					vm.topKPush(v, int64(offset+i), k, isMin)
				}
			}
			return
		case VecCmpGE:
			for i := 0; i < n; i++ {
				if fcol[i] >= target {
					v := vcol[i]
					if len(vm.topKHeap) == k {
						root := vm.topKHeap[0].Val
						if (!isMin && v < root) || (isMin && v > root) {
							continue
						}
					}
					vm.topKPush(v, int64(offset+i), k, isMin)
				}
			}
			return
		case VecCmpLT:
			for i := 0; i < n; i++ {
				if fcol[i] < target {
					v := vcol[i]
					if len(vm.topKHeap) == k {
						root := vm.topKHeap[0].Val
						if (!isMin && v < root) || (isMin && v > root) {
							continue
						}
					}
					vm.topKPush(v, int64(offset+i), k, isMin)
				}
			}
			return
		case VecCmpLE:
			for i := 0; i < n; i++ {
				if fcol[i] <= target {
					v := vcol[i]
					if len(vm.topKHeap) == k {
						root := vm.topKHeap[0].Val
						if (!isMin && v < root) || (isMin && v > root) {
							continue
						}
					}
					vm.topKPush(v, int64(offset+i), k, isMin)
				}
			}
			return
		case VecCmpEQ:
			for i := 0; i < n; i++ {
				if fcol[i] == target {
					v := vcol[i]
					if len(vm.topKHeap) == k {
						root := vm.topKHeap[0].Val
						if (!isMin && v < root) || (isMin && v > root) {
							continue
						}
					}
					vm.topKPush(v, int64(offset+i), k, isMin)
				}
			}
			return
		case VecCmpNE:
			for i := 0; i < n; i++ {
				if fcol[i] != target {
					v := vcol[i]
					if len(vm.topKHeap) == k {
						root := vm.topKHeap[0].Val
						if (!isMin && v < root) || (isMin && v > root) {
							continue
						}
					}
					vm.topKPush(v, int64(offset+i), k, isMin)
				}
			}
			return
		}
	}
	for i := 0; i < n; i++ {
		if (fnulls != nil && vecIsNull(fnulls, offset+i)) || (vnulls != nil && vecIsNull(vnulls, offset+i)) {
			continue
		}
		if vecCmpI64(op, fcol[i], target) {
			vm.topKPush(vcol[i], int64(offset+i), k, isMin)
		}
	}
}
