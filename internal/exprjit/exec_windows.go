//go:build (amd64 || arm64) && windows && !nojit

package exprjit

import (
	"math"
	"runtime"
	"sync"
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

// NativeJITSupported reports whether native W^X execution is compiled in.
func NativeJITSupported() bool { return true }

type execEntry struct {
	fp            uint64
	vp            *VerifiedProgram
	base          uintptr
	allocLen      uintptr
	trackID       uint64
	codePtr       uintptr
	codeNoNullPtr uintptr
	native        bool
	refs          atomic.Int64
	lastUse       atomic.Uint64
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

func (e *execEntry) dropRef() {
	if e != nil && e.refs.Add(-1) == 0 {
		e.release()
	}
}

// CompiledProgram is an immutable handle to a verified native (or fallback
// interpreted) expression program. Safe for concurrent Eval across goroutines.
type CompiledProgram struct {
	entry    *execEntry
	vp       *VerifiedProgram
	released atomic.Bool
}

// Release drops this handle's reference to the backing executable mapping.
func (cp *CompiledProgram) Release() {
	if cp != nil && cp.released.CompareAndSwap(false, true) {
		runtime.SetFinalizer(cp, nil)
		cp.entry.dropRef()
	}
}

func newCompiledHandle(e *execEntry) *CompiledProgram {
	e.refs.Add(1)
	cp := &CompiledProgram{entry: e, vp: e.vp}
	runtime.SetFinalizer(cp, func(c *CompiledProgram) { c.Release() })
	return cp
}

// IsNative reports whether cp executes verified native machine code.
func (cp *CompiledProgram) IsNative() bool {
	return cp != nil && cp.entry != nil && cp.entry.native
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
			return evalTopKF64Fast(&cp.vp.Program, in, res)
		}
		return EvalInterpreted(&cp.vp.Program, in, res)
	}
	p := &cp.vp.Program
	if err := CheckBounds(p, in); err != nil {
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

// CodeCache manages bounded W^X VirtualAlloc executable pages on Windows.
type CodeCache struct {
	mu       sync.Mutex
	maxBytes int
	used     int
	clock    uint64
	closed   bool
	entries  map[uint64]*execEntry
	pageSize int
}

// NewCodeCache creates a bounded W^X code cache (<= 0 selects DefaultCodeCacheBytes = 4 MiB).
func NewCodeCache(maxBytes int) *CodeCache {
	if maxBytes <= 0 {
		maxBytes = DefaultCodeCacheBytes
	}
	return &CodeCache{
		maxBytes: maxBytes,
		entries:  make(map[uint64]*execEntry),
		pageSize: 4096,
	}
}

// EntryCount returns the number of cached programs.
func (c *CodeCache) EntryCount() int {
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	return n
}

// UsedBytes returns total executable mapping bytes currently retained.
func (c *CodeCache) UsedBytes() int {
	c.mu.Lock()
	u := c.used
	c.mu.Unlock()
	return u
}

// Close releases all retained executable allocations.
func (c *CodeCache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	for k, e := range c.entries {
		delete(c.entries, k)
		e.dropRef()
	}
	c.used = 0
	return nil
}

// Compile verifies p, emits native machine code, verifies it statically, maps
// it W^X via VirtualAlloc(RW) -> VirtualProtect(RX) -> FlushInstructionCache,
// runs the oracle self-check, and caches it by Fingerprint().
func (c *CodeCache) Compile(p *Program) (*CompiledProgram, error) {
	vp, err := VerifyIR(p)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrCacheClosed
	}
	if e, ok := c.entries[vp.FP]; ok {
		c.clock++
		e.lastUse.Store(c.clock)
		cp := newCompiledHandle(e)
		c.mu.Unlock()
		return cp, nil
	}
	c.mu.Unlock()

	if vp.Program.Sink == SinkTopKF64 {
		e := &execEntry{fp: vp.FP, vp: vp, native: false}
		return &CompiledProgram{entry: e, vp: vp}, nil
	}
	optP, optErr := Optimize(&vp.Program)
	optVP := vp
	if optErr == nil {
		if ovp, verr := VerifyIR(optP); verr == nil {
			optVP = ovp
		}
	}

	raw, noNullRaw, err := emitAndVerifyHost(optVP)
	if err != nil {
		return nil, err
	}
	base, allocLen, trackID, codePtr, noNullPtr, err := mapWXWindowsPair(raw, noNullRaw, c.pageSize)
	if err != nil {
		e := &execEntry{fp: vp.FP, vp: vp, native: false}
		return &CompiledProgram{entry: e, vp: vp}, nil
	}

	e := &execEntry{
		fp:            vp.FP,
		vp:            optVP,
		base:          base,
		allocLen:      allocLen,
		trackID:       trackID,
		codePtr:       codePtr,
		codeNoNullPtr: noNullPtr,
		native:        true,
	}
	e.refs.Store(1)
	probe := &CompiledProgram{entry: e, vp: optVP}
	// Self-check optimized native code directly against the UNOPTIMIZED oracle vp.
	if err := VerifyCompiledAgainstOracle(probe, vp); err != nil {
		e.dropRef()
		fb := &execEntry{fp: vp.FP, vp: vp, native: false}
		return &CompiledProgram{entry: fb, vp: vp}, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		e.dropRef()
		return nil, ErrCacheClosed
	}
	if existing, ok := c.entries[vp.FP]; ok {
		e.dropRef()
		c.clock++
		existing.lastUse.Store(c.clock)
		return newCompiledHandle(existing), nil
	}
	for c.used+int(allocLen) > c.maxBytes && len(c.entries) > 0 {
		var victimKey uint64
		var victimUse uint64 = ^uint64(0)
		for k, ve := range c.entries {
			if lu := ve.lastUse.Load(); lu < victimUse {
				victimUse = lu
				victimKey = k
			}
		}
		v := c.entries[victimKey]
		c.used -= int(v.allocLen)
		delete(c.entries, victimKey)
		v.dropRef()
	}
	c.clock++
	e.lastUse.Store(c.clock)
	c.entries[vp.FP] = e
	c.used += int(allocLen)
	return newCompiledHandle(e), nil
}

func emitAndVerifyHost(vp *VerifiedProgram) ([]byte, []byte, error) {
	switch runtime.GOARCH {
	case "arm64":
		if vp.Program.Sink == SinkHashGroupSum {
			_, raw, noNullRaw, err := EmitARM64Hash(vp)
			return raw, noNullRaw, err
		}
		if vp.UsesF64 {
			_, raw, err := EmitARM64F64(vp)
			if err != nil {
				return nil, nil, err
			}
			if EligibleForARM64F64NEON(vp) {
				if _, neonRaw, nerr := EmitARM64F64NEON(vp); nerr == nil {
					return raw, neonRaw, nil
				}
			}
			return raw, nil, nil
		}
		_, raw, err := EmitARM64(vp)
		if err != nil {
			return nil, nil, err
		}
		if EligibleForARM64NEON(vp) {
			if _, neonRaw, nerr := EmitARM64NEON(vp); nerr == nil {
				return raw, neonRaw, nil
			}
		}
		if _, noNullRaw, nerr := EmitARM64NoNull(vp); nerr == nil {
			return raw, noNullRaw, nil
		}
		return raw, nil, nil
	case "amd64":
		if vp.Program.Sink == SinkHashGroupSum {
			raw, err := EmitAMD64Hash(vp)
			return raw, nil, err
		}
		if vp.UsesF64 {
			raw, err := EmitAMD64F64(vp)
			if err != nil {
				return nil, nil, err
			}
			if hostHasAVX2() && EligibleForAMD64F64AVX2(vp) {
				if avxRaw, aerr := EmitAMD64F64AVX2(vp); aerr == nil {
					return raw, avxRaw, nil
				}
			}
			return raw, nil, nil
		}
		raw, err := EmitAMD64(vp)
		if err != nil {
			return nil, nil, err
		}
		if hostHasAVX2() && EligibleForAMD64AVX2(vp) {
			if avxRaw, aerr := EmitAMD64AVX2(vp); aerr == nil {
				return raw, avxRaw, nil
			}
		}
		if noNullRaw, nerr := EmitAMD64NoNull(vp); nerr == nil {
			return raw, noNullRaw, nil
		}
		return raw, nil, nil
	default:
		return nil, nil, ErrUnsupported
	}
}

var procRtlMoveMemory = windows.NewLazySystemDLL("kernel32.dll").NewProc("RtlMoveMemory")

func mapWXWindowsPair(code, noNullCode []byte, pageSize int) (uintptr, uintptr, uint64, uintptr, uintptr, error) {
	if pageSize <= 0 {
		pageSize = 4096
	}
	noNullOff := (len(code) + 15) &^ 15
	total := len(code)
	if len(noNullCode) > 0 {
		total = noNullOff + len(noNullCode)
	}
	allocLen := uintptr((total + pageSize - 1) &^ (pageSize - 1))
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

// CompilePacked builds, verifies, maps W^X, and self-checks a packed-column kernel.
func CompilePacked(q PackedQuery) (*CompiledPacked, error) {
	pl, err := buildPackedPlan(q)
	if err != nil {
		return nil, err
	}
	if pl.kind == packedAlwaysFalse {
		return &CompiledPacked{q: q, pl: pl, native: false}, nil
	}
	var raw []byte
	switch runtime.GOARCH {
	case "arm64":
		_, raw, err = EmitARM64Packed(pl)
	case "amd64":
		if hostHasAVX2() {
			raw, err = EmitAMD64Packed(pl)
		} else {
			return &CompiledPacked{q: q, pl: pl, native: false}, nil
		}
	default:
		return &CompiledPacked{q: q, pl: pl, native: false}, nil
	}
	if err != nil {
		return nil, err
	}
	base, allocLen, trackID, _, _, merr := mapWXWindowsPair(raw, nil, 4096)
	if merr != nil {
		return &CompiledPacked{q: q, pl: pl, native: false}, nil
	}
	cp := &CompiledPacked{q: q, pl: pl, base: base, allocLen: allocLen, trackID: trackID, native: true}
	if err := verifyPackedSelfCheck(q, cp.Eval); err != nil {
		cp.Release()
		return &CompiledPacked{q: q, pl: pl, native: false}, nil
	}
	runtime.SetFinalizer(cp, func(c *CompiledPacked) { c.Release() })
	return cp, nil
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
