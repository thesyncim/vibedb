//go:build (amd64 || arm64) && windows && !nojit

package exprjit

import (
	"math"
	"runtime"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// Windows strict W^X runtime:
//   1. VirtualAlloc(0, allocLen, MEM_COMMIT|MEM_RESERVE, PAGE_READWRITE)
//   2. Copy statically verified machine code into writable mapping
//   3. VirtualProtect(addr, allocLen, PAGE_EXECUTE_READ, &oldProt) (never RWX!)
//   4. FlushInstructionCache (needed on arm64; no-op on amd64)
//   5. Invoke via NOSPLIT|NOFRAME trampoline with runtime.KeepAlive.

func callJITCode(codePtr, argsPtr uintptr)

type execMapping struct {
	base     uintptr
	allocLen uintptr
}

func (m *execMapping) size() int { return int(m.allocLen) }
func nativePageSize() int        { return 4096 }

func (e *execEntry) mapCode(code, noNullCode []byte, pageSize int) error {
	var err error
	e.base, e.allocLen, e.trackID, e.codePtr, e.codeNoNullPtr, err = mapWXWindowsPair(code, noNullCode, pageSize)
	return err
}

func (cp *CompiledPacked) mapCode(code []byte) error {
	var err error
	cp.base, cp.allocLen, cp.trackID, _, _, err = mapWXWindowsPair(code, nil, nativePageSize())
	return err
}

func (e *execEntry) release() {
	if e.base != 0 {
		if err := windows.VirtualFree(e.base, 0, windows.MEM_RELEASE); err != nil {
			return
		}
		memlife.RecordFree(memlife.TagExprJIT, e.trackID, uint64(e.allocLen))
		e.base = 0
		e.allocLen = 0
		e.trackID = 0
		e.codePtr = 0
		e.codeNoNullPtr = 0
	}
}

// Eval executes cp in MorselRows chunks with 0 B/op and 0 allocs/op warm.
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
	allowNoNull := noNullPtr != 0
	if p.Sink == SinkFilterIndices && int(res.Count)+in.RowCount > len(in.OutIndices) {
		allowNoNull = false
	}
	argsPtr := uintptr(unsafe.Pointer(&args))
	total := in.RowCount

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

	runtime.KeepAlive(cp)
	runtime.KeepAlive(in)
	runtime.KeepAlive(&spill)
	runtime.KeepAlive(&args)
	return nil
}

var procRtlMoveMemory = windows.NewLazySystemDLL("kernel32.dll").NewProc("RtlMoveMemory")

func mapWXWindowsPair(code, noNullCode []byte, pageSize int) (uintptr, uintptr, uint64, uintptr, uintptr, error) {
	noNullOff, total, size := codeLayout(code, noNullCode, pageSize)
	allocLen := uintptr(size)
	if allocLen == 0 {
		return 0, 0, 0, 0, 0, ErrVerifyRejected
	}
	base, err := windows.VirtualAlloc(0, allocLen, windows.MEM_COMMIT|windows.MEM_RESERVE, windows.PAGE_READWRITE)
	if err != nil {
		return 0, 0, 0, 0, 0, err
	}
	trackID := memlife.RecordAlloc(memlife.TagExprJIT, uint64(allocLen))
	if len(code) > 0 {
		_, _, _ = procRtlMoveMemory.Call(base, uintptr(unsafe.Pointer(&code[0])), uintptr(len(code)))
		runtime.KeepAlive(code)
	}
	if len(noNullCode) > 0 {
		_, _, _ = procRtlMoveMemory.Call(base+uintptr(noNullOff), uintptr(unsafe.Pointer(&noNullCode[0])), uintptr(len(noNullCode)))
		runtime.KeepAlive(noNullCode)
	}
	var oldProt uint32
	if err := windows.VirtualProtect(base, allocLen, windows.PAGE_EXECUTE_READ, &oldProt); err != nil {
		if ferr := windows.VirtualFree(base, 0, windows.MEM_RELEASE); ferr == nil {
			memlife.RecordFree(memlife.TagExprJIT, trackID, uint64(allocLen))
		}
		return 0, 0, 0, 0, 0, err
	}
	flushICacheHost(base, uintptr(total))
	var noNullPtr uintptr
	if len(noNullCode) > 0 {
		noNullPtr = base + uintptr(noNullOff)
	}
	return base, allocLen, trackID, base, noNullPtr, nil
}

// CompiledPacked holds a verified Windows W^X packed-column SIMD kernel (or fallback).
type CompiledPacked struct {
	q        PackedQuery
	pl       packedPlan
	base     uintptr
	allocLen uintptr
	trackID  uint64
	native   bool
	released atomic.Bool
}

// IsNative reports whether cp executes verified native machine code.
func (cp *CompiledPacked) IsNative() bool { return cp != nil && cp.native }

// Release frees the VirtualAlloc page backing cp.
func (cp *CompiledPacked) Release() {
	if cp != nil && cp.released.CompareAndSwap(false, true) {
		runtime.SetFinalizer(cp, nil)
		if cp.base != 0 {
			if err := windows.VirtualFree(cp.base, 0, windows.MEM_RELEASE); err != nil {
				cp.released.Store(false)
				return
			}
			memlife.RecordFree(memlife.TagExprJIT, cp.trackID, uint64(cp.allocLen))
			cp.base = 0
			cp.allocLen = 0
			cp.trackID = 0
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
	callJITCode(cp.base, uintptr(unsafe.Pointer(&args)))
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
