package query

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

func (g *AdaptiveInt64GroupBy) touchDirect(i int) {
	if i < g.minTouched {
		g.minTouched = i
	}
	if i > g.maxTouched {
		g.maxTouched = i
	}
	g.directLen++
}

func (g *AdaptiveInt64GroupBy) directSlot(key int64) (int, bool) {
	if !g.anchored {
		g.anchor(key)
	}
	idx := uint64(key) - uint64(g.baseKey)
	if idx >= uint64(g.directCap) {
		g.promoteToSwiss(false)
		return 0, false
	}
	return int(idx), true
}

// AddInt64Key inserts key if absent (for COUNT(*) / DISTINCT) and increments count.
func (g *AdaptiveInt64GroupBy) AddInt64Key(key int64) bool {
	if g.mode == AdaptiveGroupModeSwiss {
		return g.swiss.AddInt64Key(key)
	}
	i, ok := g.directSlot(key)
	if !ok {
		return g.swiss.AddInt64Key(key)
	}
	if g.counts[i] == 0 {
		g.counts[i] = 1
		g.sums[i] = 0
		g.touchDirect(i)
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
	i, ok := g.directSlot(key)
	if !ok {
		g.swiss.AddInt64(key, val)
		return
	}
	c := g.counts[i]
	if c == 0 {
		g.counts[i] = 1
		g.sums[i] = val
		if g.trackMM {
			g.mins[i], g.maxs[i] = val, val
		}
		if len(g.valCounts) == g.directCap {
			g.valCounts[i] = 1
		}
		g.touchDirect(i)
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
		_ = vals[len(keys)-1]
		base := uint64(g.baseKey)
		capU := uint64(g.directCap)
		counts := g.counts
		sums := g.sums
		minT := g.minTouched
		maxT := g.maxTouched
		dlen := g.directLen
		freshBatch := g.directLen == 0 && !g.hasNull &&
			len(keys) > hyperDefaultRadixThreshold && len(keys) == len(vals) &&
			(g.swiss == nil || (g.swiss.len == 0 && !g.swiss.hyperMode && !g.swiss.hasNull && len(g.swiss.valCounts) == 0))
		for r, k := range keys {
			idx := uint64(k) - base
			if idx >= capU {
				if freshBatch {
					// No prior direct-mode state exists: discard the small
					// prefix written so far and route the full batch through
					// SwissInt64Agg.AddInt64Batch so it can dispatch straight
					// to radix-partitioned HyperExecAgg.
					if maxT >= minT {
						clear(counts[minT : maxT+1])
						clear(sums[minT : maxT+1])
					}
					g.minTouched = g.directCap
					g.maxTouched = -1
					g.directLen = 0
					g.anchored = false
					g.baseKey = 0
					if g.swiss == nil {
						g.swiss = NewSwissInt64Agg(g.directCap*2, g.trackMM)
					}
					g.mode = AdaptiveGroupModeSwiss
					g.promotions++
					g.swiss.AddInt64Batch(keys, vals, nil)
					return
				}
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
	s.AddInt64Batch(keys, vals, nil)
}

func updateNullAgg(hasNull *bool, agg *SwissAgg, vals []int64, row int, valNull bool) {
	*hasNull = true
	agg.Count++
	if valNull {
		return
	}
	v := vals[row]
	if agg.ValCount == 0 {
		agg.Sum, agg.Min, agg.Max = v, v, v
	} else {
		agg.Sum += v
		agg.Min = min(agg.Min, v)
		agg.Max = max(agg.Max, v)
	}
	agg.ValCount++
}

func updateSlotVal(counts, valCounts []uint64, sums, mins, maxs []int64, idx int, v int64, trackMM, hasVC bool) {
	counts[idx]++
	if hasVC && valCounts[idx] == 0 {
		sums[idx] = v
		if trackMM {
			mins[idx], maxs[idx] = v, v
		}
		valCounts[idx] = 1
		return
	}
	if hasVC {
		valCounts[idx]++
	}
	sums[idx] += v
	if trackMM {
		mins[idx] = min(mins[idx], v)
		maxs[idx] = max(maxs[idx], v)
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
		if g.mode == AdaptiveGroupModeSwiss {
			g.addRowNullableSwiss(row, keys, vals, keyNulls, valNulls)
			return
		}
		keyNull := keyNulls != nil && (keyNulls[row>>6]>>(uint(row)&63))&1 != 0
		valNull := vals == nil || (valNulls != nil && (valNulls[row>>6]>>(uint(row)&63))&1 != 0)
		if keyNull {
			updateNullAgg(&g.hasNull, &g.nullAgg, vals, row, valNull)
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
		hasVC := len(g.valCounts) == g.directCap
		if valNull {
			if g.counts[i] == 0 {
				g.counts[i], g.sums[i] = 1, 0
				g.minTouched, g.maxTouched = min(g.minTouched, i), max(g.maxTouched, i)
				g.directLen++
			} else {
				g.counts[i]++
			}
			return
		}
		v := vals[row]
		if g.counts[i] == 0 {
			g.counts[i], g.sums[i] = 1, v
			if g.trackMM {
				g.mins[i], g.maxs[i] = v, v
			}
			if hasVC {
				g.valCounts[i] = 1
			}
			g.minTouched, g.maxTouched = min(g.minTouched, i), max(g.maxTouched, i)
			g.directLen++
			return
		}
		updateSlotVal(g.counts, g.valCounts, g.sums, g.mins, g.maxs, i, v, g.trackMM, hasVC)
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
		updateNullAgg(&s.hasNull, &s.nullAgg, vals, row, valNull)
		return
	}
	if valNull {
		s.AddInt64Key(keys[row])
		return
	}
	v := vals[row]
	idx, inserted := s.findOrInsertSlot(keys[row])
	hasVC := len(s.valCounts) == s.cap
	if inserted {
		s.counts[idx], s.sums[idx] = 1, v
		if s.trackMM {
			s.mins[idx], s.maxs[idx] = v, v
		}
		if hasVC {
			s.valCounts[idx] = 1
		}
		return
	}
	updateSlotVal(s.counts, s.valCounts, s.sums, s.mins, s.maxs, idx, v, s.trackMM, hasVC)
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
