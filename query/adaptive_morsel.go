package query

import (
	"time"
)

const (
	// EddiesReorderInterval is the default number of morsels between dynamic
	// AND predicate reordering epochs.
	EddiesReorderInterval = 16
	// AdaptiveGroupDirectCap is the default L1d-resident direct flat array capacity
	// (2048 slots * 16 B = 32 KiB for counts+sums).
	AdaptiveGroupDirectCap = 2048
)

// EddiesPredKind identifies a zero-dispatch predicate kernel evaluated inside EddiesFilter.
type EddiesPredKind uint8

const (
	// EddiesPredI64Cmp evaluates col[row] <Cmp> Imm.
	EddiesPredI64Cmp EddiesPredKind = iota
	// EddiesPredI64Range evaluates Imm <= col[row] && col[row] <= Imm2.
	EddiesPredI64Range
	// EddiesPredDictEq evaluates u32Col[row] == uint32(Imm).
	EddiesPredDictEq
	// EddiesPredI64HashMod evaluates a computationally expensive mixing hash:
	// (splitmix64(uint64(col[row]), Rounds) % uint64(Imm)) == uint64(Imm2).
	// Models expensive UDF / regex / complex expression predicates in benchmarks and tests.
	EddiesPredI64HashMod
)

// EddiesPredicate is a pointer-free predicate descriptor for EddiesFilter.
type EddiesPredicate struct {
	Kind   EddiesPredKind
	Cmp    VecCmpOp
	ColIdx uint16
	Rounds uint16 // optional work factor for EddiesPredI64HashMod
	Imm    int64
	Imm2   int64
}

// EddiesBatch provides borrowed column slices for a single morsel (up to VecVMVectorLen rows).
// RowOffset is the starting row index into the optional null bitmaps (0 when bitmaps match row 0).
type EddiesBatch struct {
	I64       [][]int64
	I64Nulls  [][]uint64
	U32       [][]uint32
	U32Nulls  [][]uint64
	Rows      int
	RowOffset int
}

// EddiesPredStat captures observed selectivity and cost for one predicate.
type EddiesPredStat struct {
	PredIndex   int
	Selectivity float64 // smoothed passed / evaluated in [0, 1]
	CostNsRow   float64 // smoothed nanoseconds per evaluated row
	Rank        float64 // (1 - selectivity) / cost (higher runs earlier)
	Evaluated   uint64
	Passed      uint64
}

// EddiesSnapshot reports the current adaptive order and cumulative execution stats.
type EddiesSnapshot struct {
	Order        []int
	Stats        []EddiesPredStat
	Morsels      uint64
	Reorders     uint64
	TotalInRows  uint64
	TotalOutRows uint64
}

type eddiesWindowStat struct {
	evalRows uint64
	passRows uint64
	// The cheapest morsel of the window. A sum would charge a predicate for the
	// time its goroutine was descheduled.
	bestNs   int64
	bestRows int64
}

type eddiesCumStat struct {
	evalRows uint64
	passRows uint64
	emaSel   float64
	emaCost  float64
	seeded   bool
}

// EddiesFilter dynamically reorders a conjunction (AND) of predicates at morsel
// boundaries using the Eddies rank heuristic: rank = (1 - selectivity) / cost.
// Reuses two L1d-resident ping-pong selection vectors for 0 B/op, 0 allocs/op warm.
type EddiesFilter struct {
	preds    []EddiesPredicate
	order    []int
	win      []eddiesWindowStat
	cum      []eddiesCumStat
	selA     []uint16
	selB     []uint16
	interval uint64
	morsels  uint64
	reorders uint64
	inRows   uint64
	outRows  uint64
	maxBatch int
	// Scratch used strictly during epoch reordering and EvalAllMorsels (zero allocs warm).
	ranks  []float64
	subI64 [][]int64
	subU32 [][]uint32
	outBuf []uint16
	yield  *CooperativeYield
}

// NewEddiesFilter constructs a morsel-time adaptive AND predicate filter.
// If interval <= 0, EddiesReorderInterval (16) is used.
func NewEddiesFilter(preds []EddiesPredicate, interval int) *EddiesFilter {
	if interval <= 0 {
		interval = EddiesReorderInterval
	}
	n := len(preds)
	ps := make([]EddiesPredicate, n)
	copy(ps, preds)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	return &EddiesFilter{
		preds:    ps,
		order:    order,
		win:      make([]eddiesWindowStat, n),
		cum:      make([]eddiesCumStat, n),
		selA:     make([]uint16, VecVMVectorLen),
		selB:     make([]uint16, VecVMVectorLen),
		interval: uint64(interval),
		maxBatch: VecVMVectorLen,
		ranks:    make([]float64, n),
	}
}

// Reset restores initial static predicate order and clears all counters while
// keeping every backing slice allocated for zero-alloc warm reuse.
func (ef *EddiesFilter) Reset() {
	for i := range ef.order {
		ef.order[i] = i
		ef.win[i] = eddiesWindowStat{}
		ef.cum[i] = eddiesCumStat{}
		ef.ranks[i] = 0
	}
	ef.morsels = 0
	ef.reorders = 0
	ef.inRows = 0
	ef.outRows = 0
}

// Reorders returns how many times the predicate order was updated.
func (ef *EddiesFilter) Reorders() uint64 { return ef.reorders }

// Order returns a view of the current predicate evaluation order.
func (ef *EddiesFilter) Order() []int { return ef.order }

// SetYield installs an optional cooperative yield check evaluated once per
// morsel in EvalMorsel and EvalAllMorsels. Passing nil disables yielding with
// zero overhead.
func (ef *EddiesFilter) SetYield(y *CooperativeYield) { ef.yield = y }

// Snapshot copies current ordering and per-predicate statistics for inspection.
func (ef *EddiesFilter) Snapshot() EddiesSnapshot {
	n := len(ef.preds)
	order := make([]int, n)
	copy(order, ef.order)
	stats := make([]EddiesPredStat, n)
	for i := 0; i < n; i++ {
		c := ef.cum[i]
		sel := c.emaSel
		cost := c.emaCost
		if !c.seeded {
			sel = 0.5
			cost = 1.0
		}
		if cost < 0.05 {
			cost = 0.05
		}
		stats[i] = EddiesPredStat{
			PredIndex:   i,
			Selectivity: sel,
			CostNsRow:   cost,
			Rank:        (1.0 - sel) / cost,
			Evaluated:   c.evalRows,
			Passed:      c.passRows,
		}
	}
	return EddiesSnapshot{
		Order:        order,
		Stats:        stats,
		Morsels:      ef.morsels,
		Reorders:     ef.reorders,
		TotalInRows:  ef.inRows,
		TotalOutRows: ef.outRows,
	}
}

// EvalMorsel evaluates all predicates in the current adaptive order over batch
// (up to VecVMVectorLen rows), writing surviving row indices into outSel[:n].
// Every ef.interval morsels, updates EWMA selectivity/cost and reorders predicates
// cheapest/most-selective first. Warm execution allocates 0 B / 0 allocs.
func (ef *EddiesFilter) EvalMorsel(batch *EddiesBatch, outSel []uint16) int {
	n := batch.Rows
	if n <= 0 {
		return 0
	}
	if ef.yield != nil {
		ef.yield.Check()
	}
	if n > len(ef.selA) {
		n = len(ef.selA)
	}
	np := len(ef.preds)
	ef.inRows += uint64(n)
	if np == 0 {
		for i := 0; i < n; i++ {
			outSel[i] = uint16(i)
		}
		ef.outRows += uint64(n)
		ef.morsels++
		return n
	}

	var curSel []uint16 // nil on first predicate means dense [0, n)
	curLen := n
	useA := true

	for step := 0; step < np; step++ {
		if curLen == 0 {
			break
		}
		pi := ef.order[step]
		p := ef.preds[pi]
		var dst []uint16
		if step == np-1 {
			dst = outSel[:n]
		} else if useA {
			dst = ef.selA[:n]
		} else {
			dst = ef.selB[:n]
		}

		t0 := time.Now()
		var nextLen int
		if curSel == nil {
			nextLen = evalEddiesPredDense(p, batch, n, dst)
		} else {
			nextLen = evalEddiesPredSel(p, batch, curSel[:curLen], dst)
		}
		dt := time.Since(t0).Nanoseconds()
		if dt < 1 {
			dt = 1
		}
		ef.win[pi].evalRows += uint64(curLen)
		ef.win[pi].passRows += uint64(nextLen)
		if w := &ef.win[pi]; w.bestRows == 0 || dt*w.bestRows < w.bestNs*int64(curLen) {
			w.bestNs, w.bestRows = dt, int64(curLen)
		}
		ef.cum[pi].evalRows += uint64(curLen)
		ef.cum[pi].passRows += uint64(nextLen)

		curSel = dst
		curLen = nextLen
		useA = !useA
	}

	ef.outRows += uint64(curLen)
	ef.morsels++
	if ef.morsels%ef.interval == 0 {
		ef.reorder()
	}
	return curLen
}

// EvalAllMorsels processes an arbitrary-length input in VecVMVectorLen tiles,
// passing each morsel's surviving relative indices to consume(offset, sel).
// Zero allocations warm.
func (ef *EddiesFilter) EvalAllMorsels(batch *EddiesBatch, consume func(offset int, sel []uint16)) {
	total := batch.Rows
	if total <= 0 {
		return
	}
	var sub EddiesBatch
	if cap(ef.subI64) < len(batch.I64) {
		ef.subI64 = make([][]int64, len(batch.I64))
	}
	sub.I64 = ef.subI64[:len(batch.I64)]
	if cap(ef.subU32) < len(batch.U32) {
		ef.subU32 = make([][]uint32, len(batch.U32))
	}
	sub.U32 = ef.subU32[:len(batch.U32)]
	if len(batch.I64Nulls) > 0 {
		sub.I64Nulls = batch.I64Nulls
	}
	if len(batch.U32Nulls) > 0 {
		sub.U32Nulls = batch.U32Nulls
	}
	if cap(ef.outBuf) < VecVMVectorLen {
		ef.outBuf = make([]uint16, VecVMVectorLen)
	}
	out := ef.outBuf[:VecVMVectorLen]
	for off := 0; off < total; off += VecVMVectorLen {
		m := total - off
		if m > VecVMVectorLen {
			m = VecVMVectorLen
		}
		for i, col := range batch.I64 {
			sub.I64[i] = col[off : off+m]
		}
		for i, col := range batch.U32 {
			sub.U32[i] = col[off : off+m]
		}
		sub.Rows = m
		sub.RowOffset = batch.RowOffset + off
		k := ef.EvalMorsel(&sub, out)
		if k > 0 && consume != nil {
			consume(off, out[:k])
		}
	}
}

func (ef *EddiesFilter) reorder() {
	np := len(ef.preds)
	const alpha = 0.65
	for i := 0; i < np; i++ {
		w := ef.win[i]
		c := &ef.cum[i]
		if w.evalRows > 0 {
			// Laplace-smoothed selectivity prevents zero-variance lock-in.
			wsel := float64(w.passRows+1) / float64(w.evalRows+2)
			wcost := float64(w.bestNs) / float64(w.bestRows)
			if wcost < 0.05 {
				wcost = 0.05
			}
			if !c.seeded {
				c.emaSel = wsel
				c.emaCost = wcost
				c.seeded = true
			} else {
				c.emaSel = alpha*wsel + (1-alpha)*c.emaSel
				c.emaCost = alpha*wcost + (1-alpha)*c.emaCost
			}
			ef.win[i] = eddiesWindowStat{}
		}
		sel := c.emaSel
		cost := c.emaCost
		if !c.seeded {
			sel = 0.5
			cost = 1.0
		}
		if cost < 0.05 {
			cost = 0.05
		}
		drop := 1.0 - sel
		if drop < 1e-6 {
			drop = 1e-6
		}
		ef.ranks[i] = drop / cost
	}

	// Insertion sort order descending by rank (tiny np, 0 allocations).
	changed := false
	for i := 1; i < np; i++ {
		pi := ef.order[i]
		ri := ef.ranks[pi]
		j := i - 1
		for j >= 0 && ef.ranks[ef.order[j]] < ri {
			ef.order[j+1] = ef.order[j]
			j--
			changed = true
		}
		ef.order[j+1] = pi
	}
	if changed {
		ef.reorders++
	}
}

func eddiesHashWork(v int64, rounds uint16) uint64 {
	x := uint64(v) ^ 0x9e3779b97f4a7c15
	if rounds == 0 {
		rounds = 1
	}
	for r := uint16(0); r < rounds; r++ {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		x = z ^ (z >> 31)
	}
	return x
}

func evalEddiesPredDense(p EddiesPredicate, b *EddiesBatch, n int, dst []uint16) int {
	ci := int(p.ColIdx)
	off0 := b.RowOffset
	switch p.Kind {
	case EddiesPredI64Cmp:
		var nulls []uint64
		if ci < len(b.I64Nulls) {
			nulls = b.I64Nulls[ci]
		}
		return vecFilterCmpI64Sel(p.Cmp, b.I64[ci][:n], nulls, off0, p.Imm, nil, dst[:0])
	case EddiesPredI64Range:
		col := b.I64[ci][:n]
		var nulls []uint64
		if ci < len(b.I64Nulls) {
			nulls = b.I64Nulls[ci]
		}
		lo, hi := p.Imm, p.Imm2
		k := 0
		if nulls == nil {
			i := 0
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] >= lo && col[i] <= hi) |
					(vecBoolU64(col[i+1] >= lo && col[i+1] <= hi) << 1) |
					(vecBoolU64(col[i+2] >= lo && col[i+2] <= hi) << 2) |
					(vecBoolU64(col[i+3] >= lo && col[i+3] <= hi) << 3) |
					(vecBoolU64(col[i+4] >= lo && col[i+4] <= hi) << 4) |
					(vecBoolU64(col[i+5] >= lo && col[i+5] <= hi) << 5) |
					(vecBoolU64(col[i+6] >= lo && col[i+6] <= hi) << 6) |
					(vecBoolU64(col[i+7] >= lo && col[i+7] <= hi) << 7)
				if m == 0 {
					continue
				}
				off := &vecCompressOffsets8[m]
				base := uint16(i)
				cnt := int(vecCompressCount8[m])
				for j := 0; j < cnt; j++ {
					dst[k+j] = base + off[j]
				}
				k += cnt
			}
			for ; i < n; i++ {
				v := col[i]
				if v >= lo && v <= hi {
					dst[k] = uint16(i)
					k++
				}
			}
			return k
		}
		for i := 0; i < n; i++ {
			if !vecIsNull(nulls, off0+i) && col[i] >= lo && col[i] <= hi {
				dst[k] = uint16(i)
				k++
			}
		}
		return k
	case EddiesPredDictEq:
		var nulls []uint64
		if ci < len(b.U32Nulls) {
			nulls = b.U32Nulls[ci]
		}
		return vecFilterDictEqU32Sel(b.U32[ci][:n], nulls, off0, uint32(p.Imm), nil, dst[:0])
	case EddiesPredI64HashMod:
		col := b.I64[ci][:n]
		var nulls []uint64
		if ci < len(b.I64Nulls) {
			nulls = b.I64Nulls[ci]
		}
		mod := uint64(p.Imm)
		want := uint64(p.Imm2)
		rounds := p.Rounds
		k := 0
		for i := 0; i < n; i++ {
			if nulls != nil && vecIsNull(nulls, off0+i) {
				continue
			}
			if eddiesHashWork(col[i], rounds)%mod == want {
				dst[k] = uint16(i)
				k++
			}
		}
		return k
	default:
		return 0
	}
}

func evalEddiesPredSel(p EddiesPredicate, b *EddiesBatch, sel, dst []uint16) int {
	ci := int(p.ColIdx)
	off0 := b.RowOffset
	switch p.Kind {
	case EddiesPredI64Cmp:
		var nulls []uint64
		if ci < len(b.I64Nulls) {
			nulls = b.I64Nulls[ci]
		}
		return vecFilterCmpI64Sel(p.Cmp, b.I64[ci], nulls, off0, p.Imm, sel, dst[:0])
	case EddiesPredI64Range:
		col := b.I64[ci]
		var nulls []uint64
		if ci < len(b.I64Nulls) {
			nulls = b.I64Nulls[ci]
		}
		lo, hi := p.Imm, p.Imm2
		k := 0
		if nulls == nil {
			for _, r := range sel {
				v := col[r]
				if v >= lo && v <= hi {
					dst[k] = r
					k++
				}
			}
			return k
		}
		for _, r := range sel {
			if !vecIsNull(nulls, off0+int(r)) && col[r] >= lo && col[r] <= hi {
				dst[k] = r
				k++
			}
		}
		return k
	case EddiesPredDictEq:
		var nulls []uint64
		if ci < len(b.U32Nulls) {
			nulls = b.U32Nulls[ci]
		}
		return vecFilterDictEqU32Sel(b.U32[ci], nulls, off0, uint32(p.Imm), sel, dst[:0])
	case EddiesPredI64HashMod:
		col := b.I64[ci]
		var nulls []uint64
		if ci < len(b.I64Nulls) {
			nulls = b.I64Nulls[ci]
		}
		mod := uint64(p.Imm)
		want := uint64(p.Imm2)
		rounds := p.Rounds
		k := 0
		for _, r := range sel {
			if nulls != nil && vecIsNull(nulls, off0+int(r)) {
				continue
			}
			if eddiesHashWork(col[r], rounds)%mod == want {
				dst[k] = r
				k++
			}
		}
		return k
	default:
		return 0
	}
}
