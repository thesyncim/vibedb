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

// AdaptiveGroupMode reports the current execution representation of AdaptiveInt64GroupBy.
type AdaptiveGroupMode uint8

const (
	// AdaptiveGroupModeDirect uses an L1d-resident direct flat array indexed by (key - baseKey).
	AdaptiveGroupModeDirect AdaptiveGroupMode = iota
	// AdaptiveGroupModeSwiss uses the pointer-free (noscan) 16-way SIMD SwissInt64Agg table.
	AdaptiveGroupModeSwiss
)

// AdaptiveInt64GroupBy starts in a zero-hash L1d-resident direct flat array for dense
// small-key domains and seamlessly promotes mid-query to the pointer-free 16-way SIMD
// SwissInt64Agg table whenever a key falls outside [baseKey, baseKey+directCap).
// Both modes share exact aggregate state parity; warm resets retain all backing slabs
// so repeated dense OR promoted queries run with 0 B/op, 0 allocs/op.
type AdaptiveInt64GroupBy struct {
	mode       AdaptiveGroupMode
	trackMM    bool
	directCap  int
	baseKey    int64
	anchored   bool
	promotions uint64

	// Direct flat array slabs (100% pointer-free noscan).
	counts     []uint64
	valCounts  []uint64 // lazily allocated only when nullable APIs are used
	sums       []int64
	mins       []int64
	maxs       []int64
	directLen  int
	minTouched int
	maxTouched int
	hasNull    bool
	nullAgg    SwissAgg

	// Promoted flat noscan 16-way SIMD SwissTable (lazily allocated once, retained across Reset).
	swiss *SwissInt64Agg
}

// NewAdaptiveInt64GroupBy creates an AdaptiveInt64GroupBy starting in direct array mode
// with directCap slots (defaults to AdaptiveGroupDirectCap = 2048 if directCap <= 0).
func NewAdaptiveInt64GroupBy(directCap int, trackMinMax bool) *AdaptiveInt64GroupBy {
	if directCap <= 0 {
		directCap = AdaptiveGroupDirectCap
	}
	g := &AdaptiveInt64GroupBy{
		mode:       AdaptiveGroupModeDirect,
		trackMM:    trackMinMax,
		directCap:  directCap,
		counts:     make([]uint64, directCap),
		sums:       make([]int64, directCap),
		minTouched: directCap,
		maxTouched: -1,
	}
	if trackMinMax {
		g.mins = make([]int64, directCap)
		g.maxs = make([]int64, directCap)
	}
	return g
}

// Mode returns the active representation (Direct or Swiss).
func (g *AdaptiveInt64GroupBy) Mode() AdaptiveGroupMode { return g.mode }

// Promotions returns the cumulative number of direct->Swiss promotions.
func (g *AdaptiveInt64GroupBy) Promotions() uint64 { return g.promotions }

// Len returns the number of distinct groups (including the NULL group if seen).
func (g *AdaptiveInt64GroupBy) Len() int {
	if g.mode == AdaptiveGroupModeSwiss {
		return g.swiss.Len()
	}
	if g.hasNull {
		return g.directLen + 1
	}
	return g.directLen
}

// BytesUsed returns total backing slab bytes allocated (all pointer-free noscan).
func (g *AdaptiveInt64GroupBy) BytesUsed() int {
	n := len(g.counts)*8 + len(g.sums)*8 + len(g.mins)*8 + len(g.maxs)*8 + len(g.valCounts)*8
	if g.swiss != nil {
		n += g.swiss.BytesUsed()
	}
	return n
}

// Reset clears all groups while retaining both direct array slabs and any previously
// allocated SwissInt64Agg slab so subsequent dense or promoted queries allocate 0 bytes.
func (g *AdaptiveInt64GroupBy) Reset() {
	if g.mode == AdaptiveGroupModeSwiss && g.swiss != nil {
		g.swiss.Reset()
	}
	if g.maxTouched >= g.minTouched {
		lo := g.minTouched
		hi := g.maxTouched + 1
		clear(g.counts[lo:hi])
		clear(g.sums[lo:hi])
		if len(g.valCounts) == g.directCap {
			clear(g.valCounts[lo:hi])
		}
		if g.trackMM {
			clear(g.mins[lo:hi])
			clear(g.maxs[lo:hi])
		}
	}
	g.directLen = 0
	g.minTouched = g.directCap
	g.maxTouched = -1
	g.anchored = false
	g.baseKey = 0
	g.hasNull = false
	g.nullAgg = SwissAgg{}
	g.mode = AdaptiveGroupModeDirect
}

func (g *AdaptiveInt64GroupBy) anchor(key int64) {
	if uint64(key) < uint64(g.directCap) {
		g.baseKey = 0
	} else {
		g.baseKey = key
	}
	g.anchored = true
}

func (g *AdaptiveInt64GroupBy) ensureDirectValCounts() {
	if len(g.valCounts) == g.directCap {
		return
	}
	vc := make([]uint64, g.directCap)
	if g.maxTouched >= g.minTouched {
		for i := g.minTouched; i <= g.maxTouched; i++ {
			if g.counts[i] > 0 {
				vc[i] = g.counts[i]
			}
		}
	}
	g.valCounts = vc
}

func (g *AdaptiveInt64GroupBy) promoteToSwiss(hasValNulls bool) {
	capHint := g.directCap * 2
	if g.directLen*2 > capHint {
		capHint = g.directLen * 2
	}
	if g.swiss == nil {
		g.swiss = NewSwissInt64Agg(capHint, g.trackMM)
	}
	s := g.swiss
	if hasValNulls || len(g.valCounts) == g.directCap {
		s.ensureValCounts()
	}
	copyVC := len(s.valCounts) == s.cap
	hasDirectVC := len(g.valCounts) == g.directCap
	base := g.baseKey
	if g.maxTouched >= g.minTouched {
		for i := g.minTouched; i <= g.maxTouched; i++ {
			c := g.counts[i]
			if c == 0 {
				continue
			}
			k := base + int64(i)
			slot, _ := s.findOrInsertSlot(k)
			s.counts[slot] = c
			s.sums[slot] = g.sums[i]
			if g.trackMM {
				s.mins[slot] = g.mins[i]
				s.maxs[slot] = g.maxs[i]
			}
			if copyVC {
				if hasDirectVC {
					s.valCounts[slot] = g.valCounts[i]
				} else {
					s.valCounts[slot] = c
				}
			}
		}
	}
	if g.hasNull {
		s.hasNull = true
		s.nullAgg = g.nullAgg
	}
	g.mode = AdaptiveGroupModeSwiss
	g.promotions++
}

// AddInt64Key inserts key if absent (for COUNT(*) / DISTINCT) and increments count.
func (g *AdaptiveInt64GroupBy) AddInt64Key(key int64) bool {
	if g.mode == AdaptiveGroupModeSwiss {
		return g.swiss.AddInt64Key(key)
	}
	if !g.anchored {
		g.anchor(key)
	}
	idx := uint64(key) - uint64(g.baseKey)
	if idx >= uint64(g.directCap) {
		g.promoteToSwiss(false)
		return g.swiss.AddInt64Key(key)
	}
	i := int(idx)
	if g.counts[i] == 0 {
		g.counts[i] = 1
		g.sums[i] = 0
		if i < g.minTouched {
			g.minTouched = i
		}
		if i > g.maxTouched {
			g.maxTouched = i
		}
		g.directLen++
		return true
	}
	g.counts[i]++
	return false
}

// AddInt64 inserts or updates one non-NULL (key, val) observation.
func (g *AdaptiveInt64GroupBy) AddInt64(key, val int64) {
	if g.mode == AdaptiveGroupModeSwiss {
		g.swiss.AddInt64(key, val)
		return
	}
	if !g.anchored {
		g.anchor(key)
	}
	idx := uint64(key) - uint64(g.baseKey)
	if idx >= uint64(g.directCap) {
		g.promoteToSwiss(false)
		g.swiss.AddInt64(key, val)
		return
	}
	i := int(idx)
	c := g.counts[i]
	if c == 0 {
		g.counts[i] = 1
		g.sums[i] = val
		if g.trackMM {
			g.mins[i] = val
			g.maxs[i] = val
		}
		if len(g.valCounts) == g.directCap {
			g.valCounts[i] = 1
		}
		if i < g.minTouched {
			g.minTouched = i
		}
		if i > g.maxTouched {
			g.maxTouched = i
		}
		g.directLen++
		return
	}
	g.counts[i] = c + 1
	g.sums[i] += val
	if g.trackMM {
		if val < g.mins[i] {
			g.mins[i] = val
		}
		if val > g.maxs[i] {
			g.maxs[i] = val
		}
	}
	if len(g.valCounts) == g.directCap {
		g.valCounts[i]++
	}
}

// AddInt64Batch aggregates a batch of keys and optional vals (nil for COUNT(*)/DISTINCT),
// filtered by optional selection vector sel.
func (g *AdaptiveInt64GroupBy) AddInt64Batch(keys, vals []int64, sel []uint16) {
	if len(keys) == 0 || (sel != nil && len(sel) == 0) {
		return
	}
	if g.mode == AdaptiveGroupModeSwiss {
		g.addBatchSwiss(keys, vals, sel)
		return
	}
	if sel == nil && vals != nil && !g.trackMM && len(g.valCounts) != g.directCap {
		if !g.anchored {
			g.anchor(keys[0])
		}
		base := uint64(g.baseKey)
		capU := uint64(g.directCap)
		counts := g.counts
		sums := g.sums
		minT := g.minTouched
		maxT := g.maxTouched
		dlen := g.directLen
		for r, k := range keys {
			idx := uint64(k) - base
			if idx >= capU {
				g.minTouched = minT
				g.maxTouched = maxT
				g.directLen = dlen
				g.promoteToSwiss(false)
				g.addBatchSwiss(keys[r:], vals[r:], nil)
				return
			}
			i := int(idx)
			c := counts[i]
			if c == 0 {
				if i < minT {
					minT = i
				}
				if i > maxT {
					maxT = i
				}
				dlen++
			}
			counts[i] = c + 1
			sums[i] += vals[r]
		}
		g.minTouched = minT
		g.maxTouched = maxT
		g.directLen = dlen
		return
	}
	if sel != nil {
		if vals == nil {
			for _, row := range sel {
				g.AddInt64Key(keys[row])
			}
			return
		}
		for _, row := range sel {
			g.AddInt64(keys[row], vals[row])
		}
		return
	}
	if vals == nil {
		for _, k := range keys {
			g.AddInt64Key(k)
		}
		return
	}
	for i, k := range keys {
		g.AddInt64(k, vals[i])
	}
}

func (g *AdaptiveInt64GroupBy) addBatchSwiss(keys, vals []int64, sel []uint16) {
	s := g.swiss
	if sel != nil {
		if vals == nil {
			for _, row := range sel {
				s.AddInt64Key(keys[row])
			}
			return
		}
		for _, row := range sel {
			s.AddInt64(keys[row], vals[row])
		}
		return
	}
	if vals == nil {
		for _, k := range keys {
			s.AddInt64Key(k)
		}
		return
	}
	for i, k := range keys {
		s.AddInt64(k, vals[i])
	}
}

// AddInt64BatchNullable aggregates a batch with optional key/value NULL bitmaps
// (bit i == 1 means row i is NULL).
func (g *AdaptiveInt64GroupBy) AddInt64BatchNullable(keys, vals []int64, keyNulls, valNulls []uint64, sel []uint16) {
	if g.mode == AdaptiveGroupModeSwiss {
		if sel == nil {
			g.swiss.AddInt64BatchNullable(keys, vals, keyNulls, valNulls, nil)
			return
		}
		// Apply selected rows directly without allocating a []uint32 copy.
		if valNulls != nil {
			g.swiss.ensureValCounts()
		}
		for _, r := range sel {
			g.addRowNullableSwiss(int(r), keys, vals, keyNulls, valNulls)
		}
		return
	}
	if valNulls != nil {
		g.ensureDirectValCounts()
	}
	apply := func(row int) {
		keyNull := keyNulls != nil && (keyNulls[row>>6]>>(uint(row)&63))&1 != 0
		valNull := vals == nil || (valNulls != nil && (valNulls[row>>6]>>(uint(row)&63))&1 != 0)
		if g.mode == AdaptiveGroupModeSwiss {
			g.addRowNullableSwiss(row, keys, vals, keyNulls, valNulls)
			return
		}
		if keyNull {
			g.hasNull = true
			g.nullAgg.Count++
			if !valNull {
				v := vals[row]
				if g.nullAgg.ValCount == 0 {
					g.nullAgg.Sum = v
					g.nullAgg.Min = v
					g.nullAgg.Max = v
				} else {
					g.nullAgg.Sum += v
					if v < g.nullAgg.Min {
						g.nullAgg.Min = v
					}
					if v > g.nullAgg.Max {
						g.nullAgg.Max = v
					}
				}
				g.nullAgg.ValCount++
			}
			return
		}
		k := keys[row]
		if !g.anchored {
			g.anchor(k)
		}
		idx := uint64(k) - uint64(g.baseKey)
		if idx >= uint64(g.directCap) {
			g.promoteToSwiss(valNulls != nil)
			g.addRowNullableSwiss(row, keys, vals, keyNulls, valNulls)
			return
		}
		i := int(idx)
		if valNull {
			if g.counts[i] == 0 {
				g.counts[i] = 1
				g.sums[i] = 0
				if i < g.minTouched {
					g.minTouched = i
				}
				if i > g.maxTouched {
					g.maxTouched = i
				}
				g.directLen++
			} else {
				g.counts[i]++
			}
			return
		}
		v := vals[row]
		if g.counts[i] == 0 {
			g.counts[i] = 1
			g.sums[i] = v
			if g.trackMM {
				g.mins[i] = v
				g.maxs[i] = v
			}
			if len(g.valCounts) == g.directCap {
				g.valCounts[i] = 1
			}
			if i < g.minTouched {
				g.minTouched = i
			}
			if i > g.maxTouched {
				g.maxTouched = i
			}
			g.directLen++
			return
		}
		g.counts[i]++
		if len(g.valCounts) == g.directCap {
			if g.valCounts[i] == 0 {
				g.sums[i] = v
				if g.trackMM {
					g.mins[i] = v
					g.maxs[i] = v
				}
			} else {
				g.sums[i] += v
				if g.trackMM {
					if v < g.mins[i] {
						g.mins[i] = v
					}
					if v > g.maxs[i] {
						g.maxs[i] = v
					}
				}
			}
			g.valCounts[i]++
			return
		}
		g.sums[i] += v
		if g.trackMM {
			if v < g.mins[i] {
				g.mins[i] = v
			}
			if v > g.maxs[i] {
				g.maxs[i] = v
			}
		}
	}
	if sel != nil {
		for _, r := range sel {
			apply(int(r))
		}
		return
	}
	for r := range keys {
		apply(r)
	}
}

func (g *AdaptiveInt64GroupBy) addRowNullableSwiss(row int, keys, vals []int64, keyNulls, valNulls []uint64) {
	s := g.swiss
	keyNull := keyNulls != nil && (keyNulls[row>>6]>>(uint(row)&63))&1 != 0
	valNull := vals == nil || (valNulls != nil && (valNulls[row>>6]>>(uint(row)&63))&1 != 0)
	if keyNull {
		s.hasNull = true
		s.nullAgg.Count++
		if !valNull {
			v := vals[row]
			if s.nullAgg.ValCount == 0 {
				s.nullAgg.Sum = v
				s.nullAgg.Min = v
				s.nullAgg.Max = v
			} else {
				s.nullAgg.Sum += v
				if v < s.nullAgg.Min {
					s.nullAgg.Min = v
				}
				if v > s.nullAgg.Max {
					s.nullAgg.Max = v
				}
			}
			s.nullAgg.ValCount++
		}
		return
	}
	if valNull {
		s.AddInt64Key(keys[row])
		return
	}
	v := vals[row]
	idx, inserted := s.findOrInsertSlot(keys[row])
	if inserted {
		s.counts[idx] = 1
		s.sums[idx] = v
		if s.trackMM {
			s.mins[idx] = v
			s.maxs[idx] = v
		}
		if len(s.valCounts) == s.cap {
			s.valCounts[idx] = 1
		}
		return
	}
	s.counts[idx]++
	if len(s.valCounts) == s.cap {
		if s.valCounts[idx] == 0 {
			s.sums[idx] = v
			if s.trackMM {
				s.mins[idx] = v
				s.maxs[idx] = v
			}
		} else {
			s.sums[idx] += v
			if s.trackMM {
				if v < s.mins[idx] {
					s.mins[idx] = v
				}
				if v > s.maxs[idx] {
					s.maxs[idx] = v
				}
			}
		}
		s.valCounts[idx]++
		return
	}
	s.sums[idx] += v
	if s.trackMM {
		if v < s.mins[idx] {
			s.mins[idx] = v
		}
		if v > s.maxs[idx] {
			s.maxs[idx] = v
		}
	}
}

func (g *AdaptiveInt64GroupBy) directAggAt(i int) SwissAgg {
	c := g.counts[i]
	vc := c
	if len(g.valCounts) == g.directCap {
		vc = g.valCounts[i]
	}
	a := SwissAgg{
		Count:    c,
		ValCount: vc,
		Sum:      g.sums[i],
	}
	if g.trackMM && vc > 0 {
		a.Min = g.mins[i]
		a.Max = g.maxs[i]
	}
	return a
}

// LookupInt64 returns the aggregate for key and whether key is present.
func (g *AdaptiveInt64GroupBy) LookupInt64(key int64) (SwissAgg, bool) {
	if g.mode == AdaptiveGroupModeSwiss {
		return g.swiss.LookupInt64(key)
	}
	if !g.anchored {
		return SwissAgg{}, false
	}
	idx := uint64(key) - uint64(g.baseKey)
	if idx >= uint64(g.directCap) || g.counts[idx] == 0 {
		return SwissAgg{}, false
	}
	return g.directAggAt(int(idx)), true
}

// LookupNull returns the NULL group's aggregate and whether any NULL key was observed.
func (g *AdaptiveInt64GroupBy) LookupNull() (SwissAgg, bool) {
	if g.mode == AdaptiveGroupModeSwiss {
		return g.swiss.LookupNull()
	}
	if !g.hasNull {
		return SwissAgg{}, false
	}
	return g.nullAgg, true
}

// ForEachInt64 visits every non-NULL group.
func (g *AdaptiveInt64GroupBy) ForEachInt64(fn func(key int64, agg SwissAgg)) {
	if g.mode == AdaptiveGroupModeSwiss {
		g.swiss.ForEachInt64(fn)
		return
	}
	if g.maxTouched < g.minTouched {
		return
	}
	base := g.baseKey
	for i := g.minTouched; i <= g.maxTouched; i++ {
		if g.counts[i] > 0 {
			fn(base+int64(i), g.directAggAt(i))
		}
	}
}
