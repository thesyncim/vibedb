package query

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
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

	// UniversalVecVM aliases share the same L1d batch width and mask geometry.
	UVecBatchRows = VecVMVectorLen
	UVecNullWords = VecVMMaskWords
	UVecShortMax  = 12 // prefix[4] + inline offset[8]

	uvecGroupWidth = 8
	uvecCtrlEmpty  = uint64(0x8080808080808080)
	uvecSWAROnes   = uint64(0x0101010101010101)
	uvecSWARLows   = uint64(0x7f7f7f7f7f7f7f7f)
	uvecMaxLoadNum = 3
	uvecMaxLoadDen = 4

	uvecHashSeed = uint64(0xa0761d6478bd642f)
	uvecHashK1   = uint64(0xe7037ed1a0b428db)
	uvecHashK2   = uint64(0x8ebc6af09c88c6e3)
	uvecHashK3   = uint64(0x589965cc75374cc3)
)

var (
	// ErrVecVMInvalidProgram indicates a malformed VecVM bytecode instruction or out-of-bounds register/column.
	ErrVecVMInvalidProgram = errors.New("query: invalid VecVM program")
	// ErrVecVMGroupDomainExceeded indicates a dictionary group code exceeded the configured group array capacity.
	ErrVecVMGroupDomainExceeded = errors.New("query: VecVM group code exceeds configured domain")
	// ErrUVecInvalidProgram reports an invalid UniversalVecVM bytecode instruction or register index.
	ErrUVecInvalidProgram = errors.New("query: invalid universal vecvm program")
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
	// VecFlagUseSel restricts execution to active rows in sel[SrcB].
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
	for m := range 256 {
		k := 0
		for b := range 8 {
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
// Not safe for concurrent use by multiple goroutines.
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

	groupSums    []int64
	groupCounts  []uint64
	groupMaxUsed int
	groupCap     int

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
		n := min(vm.groupMaxUsed, len(vm.groupCounts))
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

// TopKResults writes retained top-K entries into dst in final sorted order
// (descending for max-top-K, ascending for min-top-K; ties broken by RowID ascending)
// without allocating when n <= len(vm.topKScratch) and cap(dst) >= n.
func (vm *VecVM) TopKResults(dst []VecTopKEntry) []VecTopKEntry {
	n := len(vm.topKHeap)
	if n == 0 {
		return dst[:0]
	}
	var tmp []VecTopKEntry
	if n <= len(vm.topKScratch) {
		tmp = vm.topKScratch[:n]
	} else if cap(dst) >= n {
		tmp = dst[:n]
	} else {
		tmp = make([]VecTopKEntry, n)
	}
	copy(tmp, vm.topKHeap)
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

func vecTopKOutBefore(a, b VecTopKEntry, isMin bool) bool {
	if a.Val != b.Val {
		if isMin {
			return a.Val < b.Val
		}
		return a.Val > b.Val
	}
	return a.RowID < b.RowID
}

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

func (vm *VecVM) topKPushCandidate(v int64, rowID int64, k int, isMin bool) {
	if len(vm.topKHeap) == k {
		root := vm.topKHeap[0].Val
		if (!isMin && v < root) || (isMin && v > root) {
			return
		}
	}
	vm.topKPush(v, rowID, k, isMin)
}

func (vm *VecVM) topKPush(val, rowID int64, k int, isMin bool) {
	h := vm.topKHeap
	e := VecTopKEntry{Val: val, RowID: rowID}
	if len(h) < k {
		h = append(h, e)
		vm.topKHeap = h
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
	if !vecTopKWorse(h[0], e, isMin) {
		return
	}
	h[0] = e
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
		n := min(VecVMVectorLen, totalRows-offset)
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
			dstCap := VecVMNumSelRegs
			if ins.Flags&VecFlagOutMask != 0 {
				dstCap = VecVMNumMaskRegs
			}
			srcCap := VecVMNumI64Regs
			if ins.Flags&VecFlagDirectCol != 0 {
				srcCap = len(in.I64)
			}
			if int(ins.Dst) >= dstCap || int(ins.SrcA) >= srcCap ||
				(ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs) {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterCmpF64:
			srcCap := VecVMNumF64Regs
			if ins.Flags&VecFlagDirectCol != 0 {
				srcCap = len(in.F64)
			}
			if int(ins.Dst) >= VecVMNumSelRegs || int(ins.SrcA) >= srcCap ||
				(ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs) {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterDictEqU32:
			srcCap := VecVMNumU32Regs
			if ins.Flags&VecFlagDirectCol != 0 {
				srcCap = len(in.U32)
			}
			if int(ins.Dst) >= VecVMNumSelRegs || int(ins.SrcA) >= srcCap ||
				(ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs) {
				return ErrVecVMInvalidProgram
			}
		case VecOpArithMulAddI64:
			if int(ins.Dst) >= VecVMNumI64Regs || int(ins.SrcA) >= VecVMNumI64Regs ||
				(ins.Flags&VecFlagBinAdd != 0 && int(ins.SrcB) >= VecVMNumI64Regs) ||
				(ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs) {
				return ErrVecVMInvalidProgram
			}
		case VecOpSumI64:
			if int(ins.Dst) >= VecVMNumAccRegs || int(ins.SrcA) >= VecVMNumI64Regs ||
				(ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs) {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterAndSumI64:
			srcCap := VecVMNumI64Regs
			if ins.Flags&VecFlagDirectCol != 0 {
				srcCap = len(in.I64)
			}
			if int(ins.Dst) >= VecVMNumAccRegs || int(ins.SrcA) >= srcCap || int(ins.Aux) >= srcCap ||
				(ins.Flags&VecFlagUseSel != 0 && int(ins.SrcB) >= VecVMNumSelRegs) {
				return ErrVecVMInvalidProgram
			}
		case VecOpDictEqAndGroupSumU32:
			dCap, gCap, vCap := VecVMNumU32Regs, VecVMNumU32Regs, VecVMNumI64Regs
			if ins.Flags&VecFlagDirectCol != 0 {
				dCap, gCap, vCap = len(in.U32), len(in.U32), len(in.I64)
			}
			if (ins.Flags&VecFlagNoFilter == 0 && int(ins.SrcA) >= dCap) ||
				int(ins.SrcB) >= gCap || int(ins.Aux) >= vCap {
				return ErrVecVMInvalidProgram
			}
		case VecOpFilterAndTopKI64:
			srcCap := VecVMNumI64Regs
			if ins.Flags&VecFlagDirectCol != 0 {
				srcCap = len(in.I64)
			}
			if ins.Aux == 0 || int(ins.SrcA) >= srcCap || int(ins.SrcB) >= srcCap {
				return ErrVecVMInvalidProgram
			}
		default:
			return ErrVecVMInvalidProgram
		}
	}
	return nil
}

// Shared low-level helpers used by both VecVM and UniversalVecVM.

func vecNullSlice(nulls [][]uint64, colIdx int) []uint64 {
	if colIdx < len(nulls) {
		return nulls[colIdx]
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

func vecEmitMask8(out []uint16, k, i int, m uint64) int {
	if m == 0 {
		return k
	}
	off := &vecCompressOffsets8[m]
	base := uint16(i)
	cnt := int(vecCompressCount8[m])
	for j := range cnt {
		out[k+j] = base + off[j]
	}
	return k + cnt
}

func uvecMix64(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func uvecHashBytes(b []byte, seed uint64) uint64 {
	n := len(b)
	h := seed ^ uint64(n)*uvecHashK1
	i := 0
	for n-i >= 16 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[i+8:])
		h = uvecMix64(a^uvecHashK2, c^h)
		i += 16
	}
	if n-i >= 8 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[n-8:])
		h = uvecMix64(a^uvecHashK3, c^h)
	} else if n-i >= 4 {
		a := uint64(binary.LittleEndian.Uint32(b[i:]))
		c := uint64(binary.LittleEndian.Uint32(b[n-4:]))
		h = uvecMix64(a^uvecHashK3, c^h)
	} else if i < n {
		var tail uint64
		for k := i; k < n; k++ {
			tail = (tail << 8) | uint64(b[k])
		}
		h = uvecMix64(tail^uvecHashK2, h)
	}
	return uvecMix64(h, h^uvecHashK1)
}

func uvecCanonicalFloat64Bits(f float64) uint64 {
	if math.IsNaN(f) {
		return 0x7ff8000000000001
	}
	if f == 0 {
		return 0
	}
	return math.Float64bits(f)
}
