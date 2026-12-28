//go:build (arm64 || amd64 || riscv64) && unix && !nojit

package exprjit

import (
	"math"
	"runtime"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// Strict W^X lifecycle:
//   1. unix.Mmap(..., PROT_READ|PROT_WRITE, MAP_ANON|MAP_PRIVATE)
//   2. Copy verified machine-code bytes into writable mapping
//   3. Run VerifyARM64Code / VerifyAMD64Code BEFORE changing protections
//   4. unix.Mprotect(buf, PROT_READ|PROT_EXEC) (never RWX simultaneously!)
//   5. Flush instruction cache on arm64
//   6. Invoke via 3-instruction NOSPLIT|NOFRAME leaf trampoline with KeepAlive

func callJITCode(codePtr, argsPtr uintptr)

type execMapping struct {
	mem []byte
}

func (m *execMapping) size() int { return len(m.mem) }
func nativePageSize() int        { return unix.Getpagesize() }

func (e *execEntry) mapCode(code, noNullCode []byte, pageSize int) error {
	var err error
	e.mem, e.trackID, e.codePtr, e.codeNoNullPtr, err = mapWXExecutablePair(code, noNullCode, pageSize)
	return err
}

func (cp *CompiledPacked) mapCode(code []byte) error {
	var err error
	cp.mem, cp.trackID, cp.codePtr, _, err = mapWXExecutablePair(code, nil, nativePageSize())
	return err
}

func (e *execEntry) release() {
	if e.mem != nil {
		mem := e.mem
		id := e.trackID
		if err := unix.Munmap(mem); err != nil {
			// Leave e.mem and e.trackID intact so live charge stays exact.
			return
		}
		memlife.RecordFree(memlife.TagExprJIT, id, uint64(cap(mem)))
		e.mem = nil
		e.trackID = 0
		e.codePtr = 0
		e.codeNoNullPtr = 0
	}
}

// Eval executes cp in MorselRows chunks so Go safepoints and async preemption
// remain responsive. Performs 0 B/op and 0 allocs/op warm.
func (cp *CompiledProgram) Eval(in *EvalInput, res *EvalResult) error {
	if cp == nil || cp.vp == nil || res == nil {
		return ErrBounds
	}
	if cp.released.Load() {
		memlife.RecordUseAfterClose(memlife.TagExprJIT)
		return ErrCacheClosed
	}
	if !cp.IsNative() {
		if cp.vp.Program.Sink == SinkTopKF64 {
			return cp.vp.Program.evalTopKF64Fast(in, res)
		}
		return EvalInterpreted(&cp.vp.Program, in, res)
	}
	p := &cp.vp.Program
	if err := p.CheckBounds(in); err != nil {
		return err
	}
	if in.RowCount == 0 {
		return nil
	}

	var args batchArgs
	var spill [MaxOps]int64
	args.Spill = uintptr(unsafe.Pointer(&spill[0]))
	args.OutCount = res.Count
	if p.Sink == SinkSumF64 || p.Sink == SinkMinMaxSumCountF64 {
		args.OutSum = int64(math.Float64bits(res.SumF64))
		args.OutMin = int64(math.Float64bits(res.MinF64))
		args.OutMax = int64(math.Float64bits(res.MaxF64))
	} else {
		args.OutSum = res.Sum
		args.OutMin = res.Min
		args.OutMax = res.Max
	}
	if res.HasMin {
		args.HasMin = 1
	}
	args.MaxGroups = uint64(p.MaxGroups)

	if cp.vp.UsesBitset && len(in.Bitset) > 0 {
		args.BitsetPtr = uintptr(unsafe.Pointer(&in.Bitset[0]))
		if in.BitsetBits > 0 {
			args.BitsetBits = in.BitsetBits
		} else {
			args.BitsetBits = uint64(len(in.Bitset)) * 64
		}
	}
	if cp.vp.BitsetSlotMask != 0 {
		for s := range MaxBitsets {
			if (cp.vp.BitsetSlotMask&(1<<uint8(s))) != 0 && len(in.Bitsets[s]) > 0 {
				args.BitsetSlotsPtr[s] = uintptr(unsafe.Pointer(&in.Bitsets[s][0]))
				if in.BitsetSlotsBits[s] > 0 {
					args.BitsetSlotsBits[s] = in.BitsetSlotsBits[s]
				} else {
					args.BitsetSlotsBits[s] = uint64(len(in.Bitsets[s])) * 64
				}
			}
		}
	}

	if p.Sink == SinkFilterIndices && len(in.OutIndices) > 0 {
		args.OutIndices = uintptr(unsafe.Pointer(&in.OutIndices[0]))
	}
	if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount || p.Sink == SinkGroupCodeSumF64) && len(in.GroupSums) > 0 {
		args.GroupSums = uintptr(unsafe.Pointer(&in.GroupSums[0]))
		args.GroupCounts = uintptr(unsafe.Pointer(&in.GroupCounts[0]))
	}
	if p.Sink == SinkGroupMinMaxSumCount && len(in.GroupMins) > 0 {
		args.GroupMins = uintptr(unsafe.Pointer(&in.GroupMins[0]))
		args.GroupMaxs = uintptr(unsafe.Pointer(&in.GroupMaxs[0]))
	}
	if p.Sink == SinkHashGroupSum && len(in.HashKeys) > 0 {
		args.HashKeysPtr = uintptr(unsafe.Pointer(&in.HashKeys[0]))
		args.HashSumsPtr = uintptr(unsafe.Pointer(&in.HashSums[0]))
		args.HashCountsPtr = uintptr(unsafe.Pointer(&in.HashCounts[0]))
		args.HashCap = uint64(len(in.HashKeys))
	}
	if res.HashOverflow {
		args.HashOverflow = 1
	}

	codePtr := cp.entry.codePtr
	noNullPtr := cp.entry.codeNoNullPtr
	// Branchless SinkFilterIndices writes outIndices[outCount] before incrementing;
	// only select it when res.Count + RowCount is guaranteed <= len(OutIndices).
	allowNoNull := noNullPtr != 0
	if p.Sink == SinkFilterIndices && int(res.Count)+in.RowCount > len(in.OutIndices) {
		allowNoNull = false
	}
	argsPtr := uintptr(unsafe.Pointer(&args))
	total := in.RowCount

	// Execute in MorselRows (16,384) chunks so GC safepoints never stall.
	for off := 0; off < total; off += MorselRows {
		chunk := min(MorselRows, total-off)
		args.RowCount = uint64(chunk)
		args.RowBase = uint64(in.RowBase + off)
		wordOff := off >> 6
		nWords := (chunk + 63) >> 6

		if p.Sink == SinkProjectI64 {
			args.OutI64Ptr = uintptr(unsafe.Pointer(&in.OutI64[off]))
		}
		if p.Sink == SinkProjectF64 {
			args.OutF64Ptr = uintptr(unsafe.Pointer(&in.OutF64[off]))
		}
		if (p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64) && len(in.OutNulls) > 0 {
			clear(in.OutNulls[wordOff : wordOff+nWords])
			args.OutNullsPtr = uintptr(unsafe.Pointer(&in.OutNulls[wordOff]))
		} else {
			args.OutNullsPtr = 0
		}
		if p.Sink == SinkFilterBitmask {
			clear(in.OutBitmask[wordOff : wordOff+nWords])
			args.OutBitmaskPtr = uintptr(unsafe.Pointer(&in.OutBitmask[wordOff]))
		}

		var colHasNull uint64
		for c := range p.NumCols {
			if (cp.vp.F64ColMask & (1 << uint8(c))) != 0 {
				args.F64Cols[c] = uintptr(unsafe.Pointer(&in.F64Cols[c][off]))
			} else {
				args.Cols[c] = uintptr(unsafe.Pointer(&in.Cols[c][off]))
			}
			if len(in.ColNulls[c]) > 0 {
				args.ColNulls[c] = uintptr(unsafe.Pointer(&in.ColNulls[c][wordOff]))
				colHasNull |= 1 << uint8(c)
			} else {
				args.ColNulls[c] = 0
			}
		}
		args.ColHasNull = colHasNull

		if allowNoNull && colHasNull == 0 {
			callJITCode(noNullPtr, argsPtr)
		} else {
			callJITCode(codePtr, argsPtr)
		}
	}

	res.Count = args.OutCount
	if p.Sink == SinkSumF64 || p.Sink == SinkMinMaxSumCountF64 {
		res.SumF64 = math.Float64frombits(uint64(args.OutSum))
		res.MinF64 = math.Float64frombits(uint64(args.OutMin))
		res.MaxF64 = math.Float64frombits(uint64(args.OutMax))
	} else {
		res.Sum = args.OutSum
		res.Min = args.OutMin
		res.Max = args.OutMax
	}
	res.HasMin = args.HasMin != 0
	res.HashOverflow = args.HashOverflow != 0

	// Keep handle and all borrowed Go slices alive until after the final native call returns.
	runtime.KeepAlive(cp)
	runtime.KeepAlive(in)
	runtime.KeepAlive(&spill)
	runtime.KeepAlive(&args)
	return nil
}

func mapWXExecutablePair(code, noNullCode []byte, pageSize int) ([]byte, uint64, uintptr, uintptr, error) {
	noNullOff, total, allocLen := codeLayout(code, noNullCode, pageSize)
	if allocLen == 0 {
		return nil, 0, 0, 0, ErrVerifyRejected
	}
	mem, err := unix.Mmap(-1, 0, allocLen, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	trackID := memlife.RecordAlloc(memlife.TagExprJIT, uint64(cap(mem)))
	copy(mem, code)
	if len(noNullCode) > 0 {
		copy(mem[noNullOff:], noNullCode)
	}
	if err := unix.Mprotect(mem, unix.PROT_READ|unix.PROT_EXEC); err != nil {
		if uerr := unix.Munmap(mem); uerr == nil {
			memlife.RecordFree(memlife.TagExprJIT, trackID, uint64(cap(mem)))
		}
		return nil, 0, 0, 0, err
	}
	ptr := uintptr(unsafe.Pointer(&mem[0]))
	var noNullPtr uintptr
	if len(noNullCode) > 0 {
		noNullPtr = ptr + uintptr(noNullOff)
	}
	flushICacheHost(ptr, uintptr(total))
	return mem, trackID, ptr, noNullPtr, nil
}

// CompiledPacked holds a verified native zero-decompression packed-column
// SIMD kernel (or safe pure-Go fallback) with strict W^X lifecycle.
type CompiledPacked struct {
	q        PackedQuery
	pl       packedPlan
	mem      []byte
	trackID  uint64
	codePtr  uintptr
	native   bool
	released atomic.Bool
}

// IsNative reports whether cp executes verified native machine code.
func (cp *CompiledPacked) IsNative() bool { return cp != nil && cp.native }

// Release unmaps the executable page backing cp.
func (cp *CompiledPacked) Release() {
	if cp != nil && cp.released.CompareAndSwap(false, true) {
		runtime.SetFinalizer(cp, nil)
		if cp.mem != nil {
			mem := cp.mem
			id := cp.trackID
			if err := unix.Munmap(mem); err != nil {
				cp.released.Store(false)
				return
			}
			memlife.RecordFree(memlife.TagExprJIT, id, uint64(cap(mem)))
			cp.mem = nil
			cp.trackID = 0
			cp.codePtr = 0
			cp.native = false
		}
	}
}

// Eval evaluates q directly over compressed bytes with 0 B/op and 0 allocs/op warm.
func (cp *CompiledPacked) Eval(col PackedCol, rowCount, rowBase int, outIndices []uint32, res *EvalResult) error {
	if cp == nil || res == nil || rowCount < 0 {
		return ErrBounds
	}
	if cp.released.Load() {
		memlife.RecordUseAfterClose(memlife.TagExprJIT)
		return ErrCacheClosed
	}
	if !cp.native {
		return EvalPackedFallback(cp.q, col, rowCount, rowBase, outIndices, res)
	}
	if cp.q.Width != col.Width || cp.q.Base != col.Base {
		return ErrInvalidIR
	}
	stride := int(cp.q.Width >> 3)
	if len(col.Data) < rowCount*stride {
		return ErrBounds
	}
	if cp.q.Sink == SinkFilterIndices && len(outIndices) < rowCount {
		return ErrBounds
	}
	if rowCount == 0 || cp.pl.kind == packedAlwaysFalse {
		return nil
	}
	var args packedArgs
	args.DataPtr = uintptr(unsafe.Pointer(&col.Data[0]))
	args.RowCount = uint64(rowCount)
	args.RowBase = uint64(rowBase)
	args.OutCount = res.Count
	if cp.q.Sink == SinkFilterIndices && len(outIndices) > 0 {
		args.OutIndices = uintptr(unsafe.Pointer(&outIndices[0]))
	}
	callJITCode(cp.codePtr, uintptr(unsafe.Pointer(&args)))
	delta := args.OutCount - res.Count
	res.Count = args.OutCount
	if cp.q.Sink == SinkSumI64 {
		res.Sum += int64(args.OutSum) + int64(delta)*cp.q.Base
	}
	runtime.KeepAlive(cp)
	runtime.KeepAlive(col.Data)
	runtime.KeepAlive(outIndices)
	runtime.KeepAlive(&args)
	return nil
}
