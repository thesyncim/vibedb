//go:build (arm64 || amd64 || riscv64) && unix && !nojit

package exprjit

import (
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// This is the ONLY file in internal/exprjit permitted to import unsafe.
// Strict W^X lifecycle:
//   1. unix.Mmap(..., PROT_READ|PROT_WRITE, MAP_ANON|MAP_PRIVATE)
//   2. Copy verified machine-code bytes into writable mapping
//   3. Run VerifyARM64Code / VerifyAMD64Code BEFORE changing protections
//   4. unix.Mprotect(buf, PROT_READ|PROT_EXEC) (never RWX simultaneously!)
//   5. Flush instruction cache on arm64
//   6. Invoke via 3-instruction NOSPLIT|NOFRAME leaf trampoline with KeepAlive

func callJITCode(codePtr, argsPtr uintptr)

// NativeJITSupported reports whether native W^X execution is compiled in.
func NativeJITSupported() bool { return true }

type execEntry struct {
	fp            uint64
	vp            *VerifiedProgram
	mem           []byte
	trackID       uint64
	codePtr       uintptr
	codeNoNullPtr uintptr
	native        bool
	refs          atomic.Int64
	lastUse       atomic.Uint64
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
// Safe to call multiple times; a finalizer also guards against omitted calls.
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

// Eval executes cp in 4,096-row morsels so Go safepoints and async preemption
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

// CodeCache manages bounded W^X executable mappings for verified expression DAGs.
// Safe for concurrent Compile, lookup, eviction, and Close calls.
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
		pageSize: unix.Getpagesize(),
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

// Close unmaps all retained executable pages and marks the cache closed.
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

// Compile verifies p, emits native machine code, verifies the machine code
// statically, maps it W^X (RW -> verify -> RX), and caches it by Fingerprint().
// If executable mapping is denied by the OS runtime, falls back gracefully to
// EvalInterpreted without failing callers.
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
		// Verifier failures are hard security errors, never silently ignored.
		return nil, err
	}

	mem, trackID, codePtr, noNullPtr, err := mapWXExecutablePair(raw, noNullRaw, c.pageSize)
	if err != nil {
		// OS runtime denied executable mmap/mprotect: safe interpreter fallback.
		e := &execEntry{fp: vp.FP, vp: vp, native: false}
		return &CompiledProgram{entry: e, vp: vp}, nil
	}

	probeEntry := &execEntry{
		fp:            vp.FP,
		vp:            optVP,
		mem:           mem,
		trackID:       trackID,
		codePtr:       codePtr,
		codeNoNullPtr: noNullPtr,
		native:        true,
	}
	probeEntry.refs.Store(1)
	probe := &CompiledProgram{entry: probeEntry, vp: optVP}
	// Self-check optimized native machine code directly against the UNOPTIMIZED oracle vp.
	if err := VerifyCompiledAgainstOracle(probe, vp); err != nil {
		// Fail closed to pure-Go interpreter if oracle self-check detects any mismatch.
		probeEntry.dropRef()
		fb := &execEntry{fp: vp.FP, vp: vp, native: false}
		return &CompiledProgram{entry: fb, vp: vp}, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		probeEntry.dropRef()
		return nil, ErrCacheClosed
	}
	if existing, ok := c.entries[vp.FP]; ok {
		probeEntry.dropRef()
		c.clock++
		existing.lastUse.Store(c.clock)
		return newCompiledHandle(existing), nil
	}
	// Evict least-recently-used entries if exceeding maxBytes.
	for c.used+len(mem) > c.maxBytes && len(c.entries) > 0 {
		var victimKey uint64
		var victimUse uint64 = ^uint64(0)
		for k, e := range c.entries {
			if lu := e.lastUse.Load(); lu < victimUse {
				victimUse = lu
				victimKey = k
			}
		}
		v := c.entries[victimKey]
		c.used -= len(v.mem)
		delete(c.entries, victimKey)
		v.dropRef()
	}
	c.clock++
	probeEntry.lastUse.Store(c.clock)
	c.entries[vp.FP] = probeEntry
	c.used += len(mem)
	return newCompiledHandle(probeEntry), nil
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
	case "riscv64":
		if vp.Program.Sink == SinkHashGroupSum {
			_, raw, err := EmitRISCV64Hash(vp)
			return raw, nil, err
		}
		if vp.UsesF64 {
			_, raw, err := EmitRISCV64F64(vp)
			return raw, nil, err
		}
		_, raw, err := EmitRISCV64(vp)
		if err != nil {
			return nil, nil, err
		}
		if _, noNullRaw, nerr := EmitRISCV64NoNull(vp); nerr == nil {
			return raw, noNullRaw, nil
		}
		return raw, nil, nil
	default:
		return nil, nil, ErrUnsupported
	}
}

func mapWXExecutablePair(code, noNullCode []byte, pageSize int) ([]byte, uint64, uintptr, uintptr, error) {
	if pageSize <= 0 {
		pageSize = 4096
	}
	noNullOff := (len(code) + 15) &^ 15
	total := len(code)
	if len(noNullCode) > 0 {
		total = noNullOff + len(noNullCode)
	}
	allocLen := (total + pageSize - 1) &^ (pageSize - 1)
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

// CompilePacked builds, statically verifies, maps W^X, and oracle-self-checks
// a zero-decompression uint8/uint16 FOR/dictionary SIMD kernel.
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
	case "riscv64":
		_, raw, err = EmitRISCV64Packed(pl)
	default:
		return &CompiledPacked{q: q, pl: pl, native: false}, nil
	}
	if err != nil {
		return nil, err
	}
	mem, trackID, ptr, _, merr := mapWXExecutablePair(raw, nil, unix.Getpagesize())
	if merr != nil {
		return &CompiledPacked{q: q, pl: pl, native: false}, nil
	}
	cp := &CompiledPacked{q: q, pl: pl, mem: mem, trackID: trackID, codePtr: ptr, native: true}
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
