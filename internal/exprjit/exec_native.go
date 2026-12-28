//go:build !nojit && (((arm64 || amd64 || riscv64) && unix) || ((arm64 || amd64) && windows))

package exprjit

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// NativeJITSupported reports whether native W^X execution is compiled in.
func NativeJITSupported() bool { return true }

type execEntry struct {
	vp *VerifiedProgram
	execMapping
	trackID       uint64
	codePtr       uintptr
	codeNoNullPtr uintptr
	refs          atomic.Int64
	lastUse       atomic.Uint64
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

func (e *execEntry) newHandle() *CompiledProgram {
	e.refs.Add(1)
	cp := &CompiledProgram{entry: e, vp: e.vp}
	runtime.SetFinalizer(cp, (*CompiledProgram).Release)
	return cp
}

// IsNative reports whether cp executes verified native machine code.
func (cp *CompiledProgram) IsNative() bool {
	return cp != nil && cp.entry != nil
}

type execCacheSlot struct {
	key   uint64
	entry *execEntry
}

func mixExecFP(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	return k ^ (k >> 33)
}

// CodeCache manages bounded W^X executable mappings for verified expression DAGs.
// Safe for concurrent Compile, lookup, eviction, and Close calls.
type CodeCache struct {
	mu       sync.Mutex
	maxBytes int
	used     int
	clock    uint64
	closed   bool
	entries  []execCacheSlot
	count    int
	pageSize int
}

// NewCodeCache creates a bounded W^X code cache (<= 0 selects DefaultCodeCacheBytes = 4 MiB).
func NewCodeCache(maxBytes int) *CodeCache {
	if maxBytes <= 0 {
		maxBytes = DefaultCodeCacheBytes
	}
	return &CodeCache{
		maxBytes: maxBytes,
		pageSize: nativePageSize(),
	}
}

func (c *CodeCache) lookupLocked(key uint64) *execEntry {
	if c.count == 0 {
		return nil
	}
	mask := uint64(len(c.entries) - 1)
	i := mixExecFP(key) & mask
	for {
		sl := c.entries[i]
		if sl.entry == nil {
			return nil
		}
		if sl.key == key {
			return sl.entry
		}
		i = (i + 1) & mask
	}
}

func (c *CodeCache) growLocked(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := c.entries
	c.entries = make([]execCacheSlot, newCap)
	mask := uint64(newCap - 1)
	for _, sl := range old {
		if sl.entry == nil {
			continue
		}
		i := mixExecFP(sl.key) & mask
		for c.entries[i].entry != nil {
			i = (i + 1) & mask
		}
		c.entries[i] = sl
	}
}

func (c *CodeCache) insertLocked(key uint64, e *execEntry) {
	if len(c.entries) == 0 {
		c.growLocked(16)
	} else if (c.count+1)*5 > len(c.entries)*4 {
		c.growLocked(len(c.entries) << 1)
	}
	mask := uint64(len(c.entries) - 1)
	i := mixExecFP(key) & mask
	for {
		sl := c.entries[i]
		if sl.entry == nil {
			c.entries[i] = execCacheSlot{key: key, entry: e}
			c.count++
			return
		}
		if sl.key == key {
			c.entries[i].entry = e
			return
		}
		i = (i + 1) & mask
	}
}

func (c *CodeCache) deleteSlotLocked(hole uint64) {
	mask := uint64(len(c.entries) - 1)
	c.count--
	i := hole
	for {
		i = (i + 1) & mask
		sl := c.entries[i]
		if sl.entry == nil {
			c.entries[hole] = execCacheSlot{}
			return
		}
		home := mixExecFP(sl.key) & mask
		if (i-home)&mask >= (i-hole)&mask {
			c.entries[hole] = sl
			hole = i
		}
	}
}

// EntryCount returns the number of cached programs.
func (c *CodeCache) EntryCount() int {
	c.mu.Lock()
	n := c.count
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
	for i := range c.entries {
		if e := c.entries[i].entry; e != nil {
			c.entries[i] = execCacheSlot{}
			e.dropRef()
		}
	}
	c.count = 0
	c.used = 0
	return nil
}

// Compile verifies p, emits native machine code, verifies the machine code
// statically, maps it W^X (RW -> RX), and caches it by Fingerprint().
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
	if e := c.lookupLocked(vp.FP); e != nil {
		c.clock++
		e.lastUse.Store(c.clock)
		cp := e.newHandle()
		c.mu.Unlock()
		return cp, nil
	}
	c.mu.Unlock()

	if vp.Program.Sink == SinkTopKF64 {
		return &CompiledProgram{vp: vp}, nil
	}

	// The input is already verified. Verify the optimized copy independently
	// before emitting code, retaining the original for the oracle and cache key.
	var nodes [MaxOps]Node
	optP, _ := vp.Program.optimizeCore(nil, nodes[:0])
	optVP, err := VerifyIR(&optP)
	if err != nil {
		optVP = vp
	}

	raw, noNullRaw, err := optVP.emitAndVerifyHost()
	if err != nil {
		// Verifier failures are hard security errors, never silently ignored.
		return nil, err
	}

	probeEntry := &execEntry{vp: optVP}
	if err := probeEntry.mapCode(raw, noNullRaw, c.pageSize); err != nil {
		// The OS denied an executable mapping. Keep the verified interpreter.
		return &CompiledProgram{vp: vp}, nil
	}
	probeEntry.refs.Store(1)
	probe := &CompiledProgram{entry: probeEntry, vp: optVP}
	// Self-check optimized native machine code directly against the UNOPTIMIZED oracle vp.
	if err := probe.VerifyAgainstOracle(vp); err != nil {
		// Fail closed to pure-Go interpreter if oracle self-check detects any mismatch.
		probeEntry.dropRef()
		return &CompiledProgram{vp: vp}, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		probeEntry.dropRef()
		return nil, ErrCacheClosed
	}
	if existing := c.lookupLocked(vp.FP); existing != nil {
		probeEntry.dropRef()
		c.clock++
		existing.lastUse.Store(c.clock)
		return existing.newHandle(), nil
	}
	// Evict least-recently-used entries if exceeding maxBytes.
	for c.used+probeEntry.size() > c.maxBytes && c.count > 0 {
		var victimIdx int
		var victimUse uint64 = ^uint64(0)
		for i, sl := range c.entries {
			if sl.entry == nil {
				continue
			}
			if lu := sl.entry.lastUse.Load(); lu < victimUse {
				victimUse = lu
				victimIdx = i
			}
		}
		v := c.entries[victimIdx].entry
		c.used -= v.size()
		c.deleteSlotLocked(uint64(victimIdx))
		v.dropRef()
	}
	c.clock++
	probeEntry.lastUse.Store(c.clock)
	c.insertLocked(vp.FP, probeEntry)
	c.used += probeEntry.size()
	return probeEntry.newHandle(), nil
}

// Each emitter checks eligibility and verifies its own instruction stream.
// Only optional no-null variants can fall back to the verified scalar stream.
func (vp *VerifiedProgram) emitAndVerifyHost() ([]byte, []byte, error) {
	switch runtime.GOARCH {
	case "arm64":
		if vp.Program.Sink == SinkHashGroupSum {
			_, raw, noNullRaw, err := vp.EmitARM64Hash()
			return raw, noNullRaw, err
		}
		if vp.UsesF64 {
			_, raw, err := vp.EmitARM64F64()
			if err != nil {
				return nil, nil, err
			}
			if _, neonRaw, nerr := vp.EmitARM64F64NEON(); nerr == nil {
				return raw, neonRaw, nil
			}
			return raw, nil, nil
		}
		_, raw, err := vp.EmitARM64()
		if err != nil {
			return nil, nil, err
		}
		if _, neonRaw, nerr := vp.EmitARM64NEON(); nerr == nil {
			return raw, neonRaw, nil
		}
		if _, noNullRaw, nerr := vp.EmitARM64NoNull(); nerr == nil {
			return raw, noNullRaw, nil
		}
		return raw, nil, nil
	case "amd64":
		if vp.Program.Sink == SinkHashGroupSum {
			raw, err := vp.EmitAMD64Hash()
			return raw, nil, err
		}
		if vp.UsesF64 {
			raw, err := vp.EmitAMD64F64()
			if err != nil {
				return nil, nil, err
			}
			if hostHasAVX2() {
				if avxRaw, aerr := vp.EmitAMD64F64AVX2(); aerr == nil {
					return raw, avxRaw, nil
				}
			}
			return raw, nil, nil
		}
		raw, err := vp.EmitAMD64()
		if err != nil {
			return nil, nil, err
		}
		if hostHasAVX2() {
			if avxRaw, aerr := vp.EmitAMD64AVX2(); aerr == nil {
				return raw, avxRaw, nil
			}
		}
		if noNullRaw, nerr := vp.EmitAMD64NoNull(); nerr == nil {
			return raw, noNullRaw, nil
		}
		return raw, nil, nil
	case "riscv64":
		if vp.Program.Sink == SinkHashGroupSum {
			_, raw, err := vp.EmitRISCV64Hash()
			return raw, nil, err
		}
		if vp.UsesF64 {
			_, raw, err := vp.EmitRISCV64F64()
			return raw, nil, err
		}
		_, raw, err := vp.EmitRISCV64()
		if err != nil {
			return nil, nil, err
		}
		if _, noNullRaw, nerr := vp.EmitRISCV64NoNull(); nerr == nil {
			return raw, noNullRaw, nil
		}
		return raw, nil, nil
	default:
		return nil, nil, ErrUnsupported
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
		return &CompiledPacked{q: q, pl: pl}, nil
	}
	var raw []byte
	switch runtime.GOARCH {
	case "arm64":
		_, raw, err = EmitARM64Packed(pl)
	case "amd64":
		if hostHasAVX2() {
			raw, err = EmitAMD64Packed(pl)
		} else {
			return &CompiledPacked{q: q, pl: pl}, nil
		}
	case "riscv64":
		_, raw, err = EmitRISCV64Packed(pl)
	default:
		return &CompiledPacked{q: q, pl: pl}, nil
	}
	if err != nil {
		return nil, err
	}
	cp := &CompiledPacked{q: q, pl: pl}
	if err := cp.mapCode(raw); err != nil {
		return cp, nil
	}
	cp.native = true
	if err := verifyPackedSelfCheck(q, cp.Eval); err != nil {
		cp.Release()
		return &CompiledPacked{q: q, pl: pl}, nil
	}
	runtime.SetFinalizer(cp, (*CompiledPacked).Release)
	return cp, nil
}

// Place the optional second kernel on a 16-byte boundary and round the
// mapping up to a whole number of pages on both native platforms.
func codeLayout(code, noNullCode []byte, pageSize int) (noNullOff, total, allocLen int) {
	if pageSize <= 0 {
		pageSize = 4096
	}
	noNullOff = (len(code) + 15) &^ 15
	total = len(code)
	if len(noNullCode) > 0 {
		total = noNullOff + len(noNullCode)
	}
	allocLen = (total + pageSize - 1) &^ (pageSize - 1)
	return
}
