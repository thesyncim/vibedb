package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
)

const (
	swissGroupWidth = 16
	swissCtrlEmpty  = byte(0x80)
	swissMaxLoadNum = 7 // 7/8 = 87.5% max load (14/16 slots per group)
	swissMaxLoadDen = 8
	swissMaskMul    = uint64(0x0102040810204080)
	swissSWAROnes   = uint64(0x0101010101010101)
	swissSWARHighs  = uint64(0x8080808080808080)

	swissDefaultSeed = uint64(0xa0761d6478bd642f)
	swissHashK1      = uint64(0xe7037ed1a0b428db)
	swissHashK2      = uint64(0x8ebc6af09c88c6e3)
	swissHashK3      = uint64(0x589965cc75374cc3)
	swissHashK4      = uint64(0x1d8e4e27c47d124f)
)

// ErrSwissKeyArenaFull is returned if a SwissBytesAgg key arena exceeds 4 GiB.
var ErrSwissKeyArenaFull = errors.New("query: swiss agg key arena exceeds 4 GiB")

// SwissAgg holds exact aggregate state for one distinct group.
type SwissAgg struct {
	Count    uint64
	ValCount uint64
	Sum      int64
	Min      int64
	Max      int64
}

var swissEmptyCtrl = [swissGroupWidth]byte{
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
}

func fillSwissCtrlEmpty(ctrl []byte) {
	if len(ctrl) == 0 {
		return
	}
	copy(ctrl, swissEmptyCtrl[:])
	for bp := len(swissEmptyCtrl); bp < len(ctrl); bp *= 2 {
		copy(ctrl[bp:], ctrl[:bp])
	}
}

// swissMatchH2Sparse matches byte h2 across 16 control bytes using borrow-free
// 64-bit SWAR and returns the raw high-bit masks (zero 64-bit multiplies).
func swissMatchH2Sparse(ctrl *[16]byte, h2 byte) (uint64, uint64) {
	const swarLows = uint64(0x7f7f7f7f7f7f7f7f)
	rep := swissSWAROnes * uint64(h2)
	x0 := binary.LittleEndian.Uint64(ctrl[0:8]) ^ rep
	x1 := binary.LittleEndian.Uint64(ctrl[8:16]) ^ rep
	m0 := ^(((x0 & swarLows) + swarLows) | x0) & swissSWARHighs
	m1 := ^(((x1 & swarLows) + swarLows) | x1) & swissSWARHighs
	return m0, m1
}

// swissMatchH2SWAR matches byte h2 across 16 control bytes using borrow-free
// 64-bit SWAR (exact for all byte values 0x00..0xFF). Bit i of the returned
// mask is 1 iff ctrl[i] == h2.
func swissMatchH2SWAR(ctrl *[16]byte, h2 byte) uint16 {
	m0, m1 := swissMatchH2Sparse(ctrl, h2)
	b0 := ((m0 >> 7) * swissMaskMul) >> 56
	b1 := ((m1 >> 7) * swissMaskMul) >> 56
	return uint16(b0 | (b1 << 8))
}

// swissMatchEmptySWAR reports empty slots (ctrl[i] == 0x80) across 16 bytes.
// Full slots always store h2 in [0x00, 0x7f], so only empty slots set bit 7.
func swissMatchEmptySWAR(ctrl *[16]byte) uint16 {
	m0 := binary.LittleEndian.Uint64(ctrl[0:8]) & swissSWARHighs
	m1 := binary.LittleEndian.Uint64(ctrl[8:16]) & swissSWARHighs
	b0 := ((m0 >> 7) * swissMaskMul) >> 56
	b1 := ((m1 >> 7) * swissMaskMul) >> 56
	return uint16(b0 | (b1 << 8))
}

func swissMix64(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func swissHashInt64(k int64, seed uint64) uint64 {
	return swissMix64(uint64(k)^seed, swissHashK1)
}

func swissHashBytes(b []byte, seed uint64) uint64 {
	n := len(b)
	h := seed ^ uint64(n)*swissHashK1
	i := 0
	for n-i >= 16 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[i+8:])
		h = swissMix64(a^swissHashK2, c^h)
		i += 16
	}
	if n-i >= 8 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[n-8:])
		h = swissMix64(a^swissHashK3, c^h)
	} else if n-i >= 4 {
		a := uint64(binary.LittleEndian.Uint32(b[i:]))
		c := uint64(binary.LittleEndian.Uint32(b[n-4:]))
		h = swissMix64(a^swissHashK3, c^h)
	} else if i < n {
		var tail uint64
		for k := i; k < n; k++ {
			tail = (tail << 8) | uint64(b[k])
		}
		h = swissMix64(tail^swissHashK4, h)
	}
	return swissMix64(h, h^swissHashK2)
}

func swissGroupCountForCapHint(capHint int) int {
	if capHint <= 0 {
		return 1
	}
	// Ensure ceil(capHint * 8 / 7) fits at 87.5% max load.
	needSlots := (capHint*swissMaxLoadDen + swissMaxLoadNum - 1) / swissMaxLoadNum
	groups := 1
	for groups*swissGroupWidth < needSlots {
		groups <<= 1
	}
	return groups
}

// SwissInt64Agg is a 100% pointer-free (noscan) 16-way SwissTable for
// high-cardinality int64 GROUP BY and DISTINCT aggregation at 87.5% max load.
// Every backing slice contains only primitive values, so the Go GC never scans
// the table even at hundreds of thousands of groups.
type SwissInt64Agg struct {
	ctrl      []byte // len = cap + 16 (mirror tail)
	keys      []int64
	counts    []uint64
	valCounts []uint64 // lazily allocated only when Nullable APIs are used
	sums      []int64
	mins      []int64
	maxs      []int64

	cap         int
	groupMask   uint64
	len         int
	maxLoad     int
	seed        uint64
	hasNull     bool
	nullAgg     SwissAgg
	trackMM     bool
	hyperArena  *HyperAggArena
	hyperGroups []HyperAggGroup
	hyperMode   bool
}

// NewSwissInt64Agg constructs an empty pointer-free SwissInt64Agg sized for
// capHint distinct groups without rehashing. If trackMinMax is false, mins and
// maxs slabs are not allocated to minimize memory usage.
func NewSwissInt64Agg(capHint int, trackMinMax bool) *SwissInt64Agg {
	t := &SwissInt64Agg{
		seed:    swissDefaultSeed,
		trackMM: trackMinMax,
	}
	t.alloc(swissGroupCountForCapHint(capHint))
	return t
}

func (t *SwissInt64Agg) alloc(groups int) {
	c := groups * swissGroupWidth
	ctrl := make([]byte, c+swissGroupWidth)
	fillSwissCtrlEmpty(ctrl)
	t.ctrl = ctrl
	t.keys = make([]int64, c)
	t.counts = make([]uint64, c)
	t.sums = make([]int64, c)
	if t.trackMM {
		t.mins = make([]int64, c)
		t.maxs = make([]int64, c)
	} else {
		t.mins = nil
		t.maxs = nil
	}
	t.valCounts = nil
	t.cap = c
	t.groupMask = uint64(groups - 1)
	t.len = 0
	t.maxLoad = (c * swissMaxLoadNum) / swissMaxLoadDen
}

// SetSeed configures the hash seed. Must be called when empty.
func (t *SwissInt64Agg) SetSeed(seed uint64) { t.seed = seed }

// Len returns the number of distinct groups (including the NULL group if seen).
func (t *SwissInt64Agg) Len() int {
	n := t.len
	if t.hyperMode {
		n = len(t.hyperGroups)
	}
	if t.hasNull {
		return n + 1
	}
	return n
}

// BytesUsed returns the total backing slice memory in bytes (0 Go pointers).
func (t *SwissInt64Agg) BytesUsed() int {
	n := len(t.ctrl) + len(t.keys)*8 + len(t.counts)*8 + len(t.sums)*8 +
		len(t.mins)*8 + len(t.maxs)*8 + len(t.valCounts)*8
	return n
}

// Reset clears all groups while retaining every backing slab for zero-alloc reuse.
func (t *SwissInt64Agg) Reset() {
	fillSwissCtrlEmpty(t.ctrl)
	t.len = 0
	t.hasNull = false
	t.nullAgg = SwissAgg{}
	t.hyperGroups = t.hyperGroups[:0]
	t.hyperMode = false
}

func (t *SwissInt64Agg) ensureHyperArena() *HyperAggArena {
	if t.hyperArena == nil {
		t.hyperArena = &HyperAggArena{}
	}
	return t.hyperArena
}

// flushHyper materializes finalized unique hyperGroups into the SwissTable
// directory so subsequent point lookups and incremental single-row inserts
// run in O(1) with exact parity.
func (t *SwissInt64Agg) flushHyper() {
	if !t.hyperMode {
		return
	}
	t.hyperMode = false
	groups := t.hyperGroups
	if len(groups) == 0 {
		return
	}
	needGroups := swissGroupCountForCapHint(len(groups))
	if t.cap/swissGroupWidth < needGroups {
		t.alloc(needGroups)
	} else {
		fillSwissCtrlEmpty(t.ctrl)
		t.len = 0
	}
	ctrl := t.ctrl
	keys := t.keys
	counts := t.counts
	sums := t.sums
	mins := t.mins
	maxs := t.maxs
	gMask := t.groupMask
	cCap := t.cap
	trackMM := t.trackMM
	seed := t.seed

	for i := range groups {
		gr := groups[i]
		h := swissHashInt64(gr.Key, seed)
		h2 := byte(h & 0x7f)
		g := (h >> 7) & gMask
		step := uint64(1)
		for {
			base := int(g * swissGroupWidth)
			grp := (*[16]byte)(ctrl[base:])
			if lane, ok := swissFirstEmpty(grp); ok {
				idx := base + lane
				ctrl[idx] = h2
				if idx < swissGroupWidth {
					ctrl[cCap+idx] = h2
				}
				keys[idx] = gr.Key
				counts[idx] = gr.Count
				sums[idx] = gr.Sum
				if trackMM {
					mins[idx] = gr.Min
					maxs[idx] = gr.Max
				}
				t.len++
				break
			}
			g = (g + step) & gMask
			step++
		}
	}
	t.hyperGroups = t.hyperGroups[:0]
}

func (t *SwissInt64Agg) ensureValCounts() {
	if len(t.valCounts) == t.cap {
		return
	}
	vc := make([]uint64, t.cap)
	for i := 0; i < t.cap; i++ {
		if t.ctrl[i] != swissCtrlEmpty {
			vc[i] = t.counts[i]
		}
	}
	t.valCounts = vc
}

func (t *SwissInt64Agg) grow() {
	oldCtrl := t.ctrl
	oldKeys := t.keys
	oldCounts := t.counts
	oldValCounts := t.valCounts
	oldSums := t.sums
	oldMins := t.mins
	oldMaxs := t.maxs
	oldCap := t.cap

	newGroups := (oldCap / swissGroupWidth) * 2
	if newGroups == 0 {
		newGroups = 1
	}
	hadVC := len(oldValCounts) == oldCap
	t.alloc(newGroups)
	if hadVC {
		t.valCounts = make([]uint64, t.cap)
	}
	for i := 0; i < oldCap; i++ {
		if oldCtrl[i] == swissCtrlEmpty {
			continue
		}
		k := oldKeys[i]
		h := swissHashInt64(k, t.seed)
		h2 := byte(h & 0x7f)
		g := (h >> 7) & t.groupMask
		step := uint64(1)
		for {
			grp := (*[16]byte)(t.ctrl[g*swissGroupWidth:])
			if lane, ok := swissFirstEmpty(grp); ok {
				idx := int(g*swissGroupWidth) + lane
				t.ctrl[idx] = h2
				if idx < swissGroupWidth {
					t.ctrl[t.cap+idx] = h2
				}
				t.keys[idx] = k
				t.counts[idx] = oldCounts[i]
				t.sums[idx] = oldSums[i]
				if t.trackMM {
					t.mins[idx] = oldMins[i]
					t.maxs[idx] = oldMaxs[i]
				}
				if hadVC {
					t.valCounts[idx] = oldValCounts[i]
				}
				t.len++
				break
			}
			g = (g + step) & t.groupMask
			step++
		}
	}
}

func (t *SwissInt64Agg) findOrInsertSlot(k int64) (idx int, inserted bool) {
	if t.hyperMode {
		t.flushHyper()
	}
	if t.cap == 0 {
		t.alloc(1)
	}
	h := swissHashInt64(k, t.seed)
	h2 := byte(h & 0x7f)
	g := (h >> 7) & t.groupMask
	step := uint64(1)
	for {
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(t.ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				cand := base + (bits.TrailingZeros64(m0) >> 3)
				if t.keys[cand] == k {
					return cand, false
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				cand := base + 8 + (bits.TrailingZeros64(m1) >> 3)
				if t.keys[cand] == k {
					return cand, false
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				cand := base + bits.TrailingZeros16(matches)
				if t.keys[cand] == k {
					return cand, false
				}
			}
		}
		if lane, ok := swissFirstEmpty(grp); ok {
			if t.len >= t.maxLoad {
				t.grow()
				return t.findOrInsertSlot(k)
			}
			idx = base + lane
			t.ctrl[idx] = h2
			if idx < swissGroupWidth {
				t.ctrl[t.cap+idx] = h2
			}
			t.keys[idx] = k
			t.len++
			return idx, true
		}
		g = (g + step) & t.groupMask
		step++
	}
}

// AddInt64Key inserts key if absent (for DISTINCT / COUNT(*)) and increments
// its row count. Returns true if key created a new group.
func (t *SwissInt64Agg) AddInt64Key(key int64) bool {
	idx, inserted := t.findOrInsertSlot(key)
	if inserted {
		t.counts[idx] = 1
		t.sums[idx] = 0
		if t.trackMM {
			t.mins[idx] = 0
			t.maxs[idx] = 0
		}
		if len(t.valCounts) == t.cap {
			t.valCounts[idx] = 0
		}
		return true
	}
	t.counts[idx]++
	return false
}

// AddInt64 inserts or updates one non-NULL (key, val) observation.
func (t *SwissInt64Agg) AddInt64(key, val int64) {
	idx, inserted := t.findOrInsertSlot(key)
	if inserted {
		t.counts[idx] = 1
		t.sums[idx] = val
		if t.trackMM {
			t.mins[idx] = val
			t.maxs[idx] = val
		}
		if len(t.valCounts) == t.cap {
			t.valCounts[idx] = 1
		}
		return
	}
	t.counts[idx]++
	if len(t.valCounts) == t.cap {
		if t.valCounts[idx] == 0 {
			t.sums[idx] = val
			if t.trackMM {
				t.mins[idx] = val
				t.maxs[idx] = val
			}
			t.valCounts[idx] = 1
			return
		}
		t.valCounts[idx]++
	}
	t.sums[idx] += val
	if t.trackMM {
		if val < t.mins[idx] {
			t.mins[idx] = val
		}
		if val > t.maxs[idx] {
			t.maxs[idx] = val
		}
	}
}

// AddInt64BatchHyper executes a high-cardinality non-NULL (keys, vals) GROUP BY
// directly through HyperExecAgg (8-way SWAR + automatic L1/L2 radix partitioning)
// and returns the finalized unique groups without rehashing into the SwissTable
// directory. Warm single-worker calls allocate 0 B/op, 0 allocs/op.
func (t *SwissInt64Agg) AddInt64BatchHyper(keys, vals []int64, cfg HyperConfig) ([]HyperAggGroup, error) {
	t.Reset()
	groups, err := HyperExecAgg(t.ensureHyperArena(), keys, vals, cfg)
	if err != nil {
		return nil, err
	}
	t.hyperGroups = groups
	t.hyperMode = true
	return groups, nil
}

// AddInt64Batch aggregates a batch of keys and optional vals (nil for
// COUNT(*)/DISTINCT), filtered by optional selection vector sel.
// Fresh high-cardinality non-NULL (keys, vals) batches (> hyperDefaultRadixThreshold)
// dispatch live to radix-partitioned HyperExecAgg (0 B/op, 0 allocs/op warm 1w).
func (t *SwissInt64Agg) AddInt64Batch(keys, vals []int64, sel []uint32) {
	if sel == nil && vals != nil && len(keys) == len(vals) &&
		len(keys) > hyperDefaultRadixThreshold &&
		t.len == 0 && !t.hyperMode && !t.hasNull && len(t.valCounts) == 0 {
		if groups, err := HyperExecAgg(t.ensureHyperArena(), keys, vals, HyperConfig{Workers: 1}); err == nil {
			t.hyperGroups = groups
			t.hyperMode = true
			return
		}
	}
	if sel != nil {
		if vals == nil {
			for _, row := range sel {
				t.AddInt64Key(keys[row])
			}
			return
		}
		for _, row := range sel {
			t.AddInt64(keys[row], vals[row])
		}
		return
	}
	if vals == nil {
		for _, k := range keys {
			t.AddInt64Key(k)
		}
		return
	}
	if t.hyperMode {
		t.flushHyper()
	}
	if len(t.valCounts) == t.cap {
		for i, k := range keys {
			t.AddInt64(k, vals[i])
		}
		return
	}
	if t.cap == 0 {
		t.alloc(1)
	}
	n := len(keys)
	if n == 0 {
		return
	}
	_ = vals[n-1]
	ctrl := t.ctrl
	tKeys := t.keys
	counts := t.counts
	sums := t.sums
	mins := t.mins
	maxs := t.maxs
	gMask := t.groupMask
	cCap := t.cap
	maxLoad := t.maxLoad
	tLen := t.len
	seed := t.seed
	trackMM := t.trackMM

	for i := range n {
		k := keys[i]
		v := vals[i]
		h := swissHashInt64(k, seed)
		h2 := byte(h & 0x7f)
		g := (h >> 7) & gMask
		step := uint64(1)
		for {
			base := int(g * swissGroupWidth)
			grp := (*[16]byte)(ctrl[base:])
			found := -1
			if swissUseSparseSWAR {
				m0, m1 := swissMatchH2Sparse(grp, h2)
				for ; m0 != 0; m0 &= m0 - 1 {
					cand := base + (bits.TrailingZeros64(m0) >> 3)
					if tKeys[cand] == k {
						found = cand
						break
					}
				}
				if found < 0 {
					for ; m1 != 0; m1 &= m1 - 1 {
						cand := base + 8 + (bits.TrailingZeros64(m1) >> 3)
						if tKeys[cand] == k {
							found = cand
							break
						}
					}
				}
			} else {
				for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
					cand := base + bits.TrailingZeros16(matches)
					if tKeys[cand] == k {
						found = cand
						break
					}
				}
			}
			if found >= 0 {
				counts[found]++
				sums[found] += v
				if trackMM {
					if v < mins[found] {
						mins[found] = v
					}
					if v > maxs[found] {
						maxs[found] = v
					}
				}
				break
			}
			if lane, ok := swissFirstEmpty(grp); ok {
				if tLen >= maxLoad {
					t.len = tLen
					t.grow()
					ctrl = t.ctrl
					tKeys = t.keys
					counts = t.counts
					sums = t.sums
					mins = t.mins
					maxs = t.maxs
					gMask = t.groupMask
					cCap = t.cap
					maxLoad = t.maxLoad
					tLen = t.len
					g = (h >> 7) & gMask
					step = 1
					continue
				}
				idx := base + lane
				ctrl[idx] = h2
				if idx < swissGroupWidth {
					ctrl[cCap+idx] = h2
				}
				tKeys[idx] = k
				counts[idx] = 1
				sums[idx] = v
				if trackMM {
					mins[idx] = v
					maxs[idx] = v
				}
				tLen++
				break
			}
			g = (g + step) & gMask
			step++
		}
	}
	t.len = tLen
}

// AddInt64BatchNullable aggregates a batch with optional key/value NULL bitmaps
// (bit i set means row i is NULL). NULL keys group together in a single NULL
// group; NULL values increment Count without affecting ValCount/Sum/Min/Max.
func (t *SwissInt64Agg) AddInt64BatchNullable(keys, vals []int64, keyNulls, valNulls []uint64, sel []uint32) {
	if t.hyperMode {
		t.flushHyper()
	}
	if valNulls != nil {
		t.ensureValCounts()
	}
	apply := func(row int) {
		keyNull := keyNulls != nil && (keyNulls[row>>6]>>(uint(row)&63))&1 != 0
		valNull := vals == nil || (valNulls != nil && (valNulls[row>>6]>>(uint(row)&63))&1 != 0)
		if keyNull {
			t.hasNull = true
			t.nullAgg.Count++
			if !valNull {
				v := vals[row]
				if t.nullAgg.ValCount == 0 {
					t.nullAgg.Sum = v
					t.nullAgg.Min = v
					t.nullAgg.Max = v
				} else {
					t.nullAgg.Sum += v
					if v < t.nullAgg.Min {
						t.nullAgg.Min = v
					}
					if v > t.nullAgg.Max {
						t.nullAgg.Max = v
					}
				}
				t.nullAgg.ValCount++
			}
			return
		}
		if valNull {
			t.AddInt64Key(keys[row])
			return
		}
		v := vals[row]
		idx, inserted := t.findOrInsertSlot(keys[row])
		if inserted {
			t.counts[idx] = 1
			t.sums[idx] = v
			if t.trackMM {
				t.mins[idx] = v
				t.maxs[idx] = v
			}
			if len(t.valCounts) == t.cap {
				t.valCounts[idx] = 1
			}
			return
		}
		t.counts[idx]++
		if len(t.valCounts) == t.cap {
			if t.valCounts[idx] == 0 {
				t.sums[idx] = v
				if t.trackMM {
					t.mins[idx] = v
					t.maxs[idx] = v
				}
			} else {
				t.sums[idx] += v
				if t.trackMM {
					if v < t.mins[idx] {
						t.mins[idx] = v
					}
					if v > t.maxs[idx] {
						t.maxs[idx] = v
					}
				}
			}
			t.valCounts[idx]++
			return
		}
		t.sums[idx] += v
		if t.trackMM {
			if v < t.mins[idx] {
				t.mins[idx] = v
			}
			if v > t.maxs[idx] {
				t.maxs[idx] = v
			}
		}
	}
	if sel != nil {
		for _, row := range sel {
			apply(int(row))
		}
		return
	}
	for row := range keys {
		apply(row)
	}
}

func (t *SwissInt64Agg) aggAt(idx int) SwissAgg {
	a := SwissAgg{
		Count:    t.counts[idx],
		ValCount: t.counts[idx],
		Sum:      t.sums[idx],
	}
	if len(t.valCounts) == t.cap {
		a.ValCount = t.valCounts[idx]
	}
	if t.trackMM && a.ValCount > 0 {
		a.Min = t.mins[idx]
		a.Max = t.maxs[idx]
	}
	return a
}

// LookupInt64 returns the aggregate for key and whether key exists.
func (t *SwissInt64Agg) LookupInt64(key int64) (SwissAgg, bool) {
	if t.hyperMode {
		t.flushHyper()
	}
	if t.cap == 0 {
		return SwissAgg{}, false
	}
	h := swissHashInt64(key, t.seed)
	h2 := byte(h & 0x7f)
	g := (h >> 7) & t.groupMask
	step := uint64(1)
	for {
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(t.ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				cand := base + (bits.TrailingZeros64(m0) >> 3)
				if t.keys[cand] == key {
					return t.aggAt(cand), true
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				cand := base + 8 + (bits.TrailingZeros64(m1) >> 3)
				if t.keys[cand] == key {
					return t.aggAt(cand), true
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				cand := base + bits.TrailingZeros16(matches)
				if t.keys[cand] == key {
					return t.aggAt(cand), true
				}
			}
		}
		if swissHasEmpty(grp) {
			return SwissAgg{}, false
		}
		g = (g + step) & t.groupMask
		step++
	}
}

// LookupNull returns the NULL group's aggregate and whether any NULL key was seen.
func (t *SwissInt64Agg) LookupNull() (SwissAgg, bool) {
	if !t.hasNull {
		return SwissAgg{}, false
	}
	return t.nullAgg, true
}

// ForEachInt64 visits every non-NULL group.
func (t *SwissInt64Agg) ForEachInt64(fn func(key int64, agg SwissAgg)) {
	if t.hyperMode {
		for i := range t.hyperGroups {
			gr := t.hyperGroups[i]
			a := SwissAgg{
				Count:    gr.Count,
				ValCount: gr.Count,
				Sum:      gr.Sum,
			}
			if t.trackMM && gr.Count > 0 {
				a.Min = gr.Min
				a.Max = gr.Max
			}
			fn(gr.Key, a)
		}
		return
	}
	for i := 0; i < t.cap; i++ {
		if t.ctrl[i] != swissCtrlEmpty {
			fn(t.keys[i], t.aggAt(i))
		}
	}
}

// SwissBytesAgg is a 100% pointer-free (noscan) 16-way SwissTable for
// variable-length []byte, string, and composite GROUP BY / DISTINCT keys at
// 87.5% max load. Rehashes only rebuild ctrl + slots (5 B/slot); keyArena and
// dense per-group aggregate slabs never move.
type SwissBytesAgg struct {
	ctrl      []byte   // len = cap + 16 (mirror tail)
	slots     []uint32 // dense group ID per occupied slot
	keyMeta   []uint32 // pairs [off, len] per group ID
	keyArena  []byte   // contiguous raw key bytes (0 pointers!)
	counts    []uint64
	valCounts []uint64 // lazily allocated only when Nullable APIs are used
	sums      []int64
	mins      []int64
	maxs      []int64

	cap       int
	groupMask uint64
	groups    int
	maxLoad   int
	seed      uint64
	hasNull   bool
	nullAgg   SwissAgg
	trackMM   bool
}

// NewSwissBytesAgg constructs an empty pointer-free SwissBytesAgg sized for
// capHint distinct groups without rehashing. avgKeyBytes hints initial keyArena
// capacity (defaults to 16 if <= 0).
func NewSwissBytesAgg(capHint, avgKeyBytes int, trackMinMax bool) *SwissBytesAgg {
	if avgKeyBytes <= 0 {
		avgKeyBytes = 16
	}
	t := &SwissBytesAgg{
		seed:    swissDefaultSeed,
		trackMM: trackMinMax,
	}
	t.allocIndex(swissGroupCountForCapHint(capHint))
	if capHint > 0 {
		t.keyMeta = make([]uint32, 0, capHint*2)
		t.keyArena = make([]byte, 0, capHint*avgKeyBytes)
		t.counts = make([]uint64, 0, capHint)
		t.sums = make([]int64, 0, capHint)
		if trackMinMax {
			t.mins = make([]int64, 0, capHint)
			t.maxs = make([]int64, 0, capHint)
		}
	}
	return t
}

func (t *SwissBytesAgg) allocIndex(groups int) {
	c := groups * swissGroupWidth
	ctrl := make([]byte, c+swissGroupWidth)
	fillSwissCtrlEmpty(ctrl)
	t.ctrl = ctrl
	t.slots = make([]uint32, c)
	t.cap = c
	t.groupMask = uint64(groups - 1)
	t.maxLoad = (c * swissMaxLoadNum) / swissMaxLoadDen
}

// SetSeed configures the hash seed. Must be called when empty.
func (t *SwissBytesAgg) SetSeed(seed uint64) { t.seed = seed }

// Len returns the number of distinct groups (including the NULL group if seen).
func (t *SwissBytesAgg) Len() int {
	if t.hasNull {
		return t.groups + 1
	}
	return t.groups
}

// BytesUsed returns the total backing slab memory in bytes (0 Go pointers).
func (t *SwissBytesAgg) BytesUsed() int {
	return len(t.ctrl) + len(t.slots)*4 + cap(t.keyMeta)*4 + cap(t.keyArena) +
		cap(t.counts)*8 + cap(t.valCounts)*8 + cap(t.sums)*8 + cap(t.mins)*8 + cap(t.maxs)*8
}

// Reset clears all groups while retaining every backing slab for zero-alloc reuse.
func (t *SwissBytesAgg) Reset() {
	fillSwissCtrlEmpty(t.ctrl)
	t.keyMeta = t.keyMeta[:0]
	t.keyArena = t.keyArena[:0]
	t.counts = t.counts[:0]
	t.valCounts = t.valCounts[:0]
	t.sums = t.sums[:0]
	t.mins = t.mins[:0]
	t.maxs = t.maxs[:0]
	t.groups = 0
	t.hasNull = false
	t.nullAgg = SwissAgg{}
}

func (t *SwissBytesAgg) ensureValCounts() {
	if t.valCounts != nil && len(t.valCounts) == t.groups {
		return
	}
	vc := make([]uint64, t.groups, max(t.groups, cap(t.counts)))
	copy(vc, t.counts)
	t.valCounts = vc
}

func (t *SwissBytesAgg) keyAt(gid uint32) []byte {
	off := t.keyMeta[int(gid)*2]
	ln := t.keyMeta[int(gid)*2+1]
	return t.keyArena[off : off+ln]
}

func (t *SwissBytesAgg) growIndex() {
	newGroups := (t.cap / swissGroupWidth) * 2
	if newGroups == 0 {
		newGroups = 1
	}
	t.allocIndex(newGroups)
	for gid := uint32(0); gid < uint32(t.groups); gid++ {
		k := t.keyAt(gid)
		h := swissHashBytes(k, t.seed)
		h2 := byte(h & 0x7f)
		g := (h >> 7) & t.groupMask
		step := uint64(1)
		for {
			base := int(g * swissGroupWidth)
			grp := (*[16]byte)(t.ctrl[base:])
			if lane, ok := swissFirstEmpty(grp); ok {
				idx := base + lane
				t.ctrl[idx] = h2
				if idx < swissGroupWidth {
					t.ctrl[t.cap+idx] = h2
				}
				t.slots[idx] = gid
				break
			}
			g = (g + step) & t.groupMask
			step++
		}
	}
}

func (t *SwissBytesAgg) findOrInsertGroup(key []byte, hasVal bool, val int64) (gid uint32, inserted bool, err error) {
	if t.cap == 0 {
		t.allocIndex(1)
	}
	h := swissHashBytes(key, t.seed)
	h2 := byte(h & 0x7f)
	g := (h >> 7) & t.groupMask
	step := uint64(1)
	for {
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(t.ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				cand := base + (bits.TrailingZeros64(m0) >> 3)
				gid = t.slots[cand]
				if bytes.Equal(t.keyAt(gid), key) {
					return gid, false, nil
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				cand := base + 8 + (bits.TrailingZeros64(m1) >> 3)
				gid = t.slots[cand]
				if bytes.Equal(t.keyAt(gid), key) {
					return gid, false, nil
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				cand := base + bits.TrailingZeros16(matches)
				gid = t.slots[cand]
				if bytes.Equal(t.keyAt(gid), key) {
					return gid, false, nil
				}
			}
		}
		if lane, ok := swissFirstEmpty(grp); ok {
			if t.groups >= t.maxLoad {
				t.growIndex()
				return t.findOrInsertGroup(key, hasVal, val)
			}
			arenaOff := len(t.keyArena)
			if uint64(arenaOff)+uint64(len(key)) > uint64(^uint32(0)) {
				return 0, false, ErrSwissKeyArenaFull
			}
			gid = uint32(t.groups)
			idx := base + lane
			t.ctrl[idx] = h2
			if idx < swissGroupWidth {
				t.ctrl[t.cap+idx] = h2
			}
			t.slots[idx] = gid
			t.keyArena = append(t.keyArena, key...)
			t.keyMeta = append(t.keyMeta, uint32(arenaOff), uint32(len(key)))
			t.counts = append(t.counts, 1)
			if hasVal {
				t.sums = append(t.sums, val)
				if t.trackMM {
					t.mins = append(t.mins, val)
					t.maxs = append(t.maxs, val)
				}
				if t.valCounts != nil && len(t.valCounts) == int(gid) {
					t.valCounts = append(t.valCounts, 1)
				}
			} else {
				t.sums = append(t.sums, 0)
				if t.trackMM {
					t.mins = append(t.mins, 0)
					t.maxs = append(t.maxs, 0)
				}
				if t.valCounts != nil && len(t.valCounts) == int(gid) {
					t.valCounts = append(t.valCounts, 0)
				}
			}
			t.groups++
			return gid, true, nil
		}
		g = (g + step) & t.groupMask
		step++
	}
}

// AddBytesKey inserts key if absent (for DISTINCT / COUNT(*)) and increments
// its row count. Returns (gid, inserted, err).
func (t *SwissBytesAgg) AddBytesKey(key []byte) (uint32, bool, error) {
	gid, inserted, err := t.findOrInsertGroup(key, false, 0)
	if err != nil || inserted {
		return gid, inserted, err
	}
	t.counts[gid]++
	return gid, false, nil
}

// AddBytes inserts or updates one non-NULL (key, val) observation.
func (t *SwissBytesAgg) AddBytes(key []byte, val int64) error {
	gid, inserted, err := t.findOrInsertGroup(key, true, val)
	if err != nil || inserted {
		return err
	}
	t.counts[gid]++
	if len(t.valCounts) == t.groups {
		if t.valCounts[gid] == 0 {
			t.sums[gid] = val
			if t.trackMM {
				t.mins[gid] = val
				t.maxs[gid] = val
			}
			t.valCounts[gid] = 1
			return nil
		}
		t.valCounts[gid]++
	}
	t.sums[gid] += val
	if t.trackMM {
		if val < t.mins[gid] {
			t.mins[gid] = val
		}
		if val > t.maxs[gid] {
			t.maxs[gid] = val
		}
	}
	return nil
}

// AddBytesBatch aggregates a batch of byte-slice keys and optional vals (nil
// for COUNT(*)/DISTINCT), filtered by optional selection vector sel.
func (t *SwissBytesAgg) AddBytesBatch(keys [][]byte, vals []int64, sel []uint32) error {
	if sel != nil {
		if vals == nil {
			for _, row := range sel {
				if _, _, err := t.AddBytesKey(keys[row]); err != nil {
					return err
				}
			}
			return nil
		}
		for _, row := range sel {
			if err := t.AddBytes(keys[row], vals[row]); err != nil {
				return err
			}
		}
		return nil
	}
	if vals == nil {
		for _, k := range keys {
			if _, _, err := t.AddBytesKey(k); err != nil {
				return err
			}
		}
		return nil
	}
	for i, k := range keys {
		if err := t.AddBytes(k, vals[i]); err != nil {
			return err
		}
	}
	return nil
}

// AddFlatBytesBatch aggregates packed pointer-free keys (data with cumulative
// ends offsets) and optional vals, filtered by optional selection vector sel.
func (t *SwissBytesAgg) AddFlatBytesBatch(data []byte, ends []uint32, vals []int64, sel []uint32) error {
	keyOf := func(row uint32) []byte {
		var start uint32
		if row > 0 {
			start = ends[row-1]
		}
		return data[start:ends[row]]
	}
	if sel != nil {
		if vals == nil {
			for _, row := range sel {
				if _, _, err := t.AddBytesKey(keyOf(row)); err != nil {
					return err
				}
			}
			return nil
		}
		for _, row := range sel {
			if err := t.AddBytes(keyOf(row), vals[row]); err != nil {
				return err
			}
		}
		return nil
	}
	if vals == nil {
		var start uint32
		for _, end := range ends {
			if _, _, err := t.AddBytesKey(data[start:end]); err != nil {
				return err
			}
			start = end
		}
		return nil
	}
	var start uint32
	for i, end := range ends {
		if err := t.AddBytes(data[start:end], vals[i]); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// AddFlatBytesBatchNullable aggregates packed pointer-free keys with optional
// key/value NULL bitmaps (bit i set means row i is NULL).
func (t *SwissBytesAgg) AddFlatBytesBatchNullable(data []byte, ends []uint32, vals []int64, keyNulls, valNulls []uint64, sel []uint32) error {
	if valNulls != nil {
		t.ensureValCounts()
	}
	keyOf := func(row int) []byte {
		var start uint32
		if row > 0 {
			start = ends[row-1]
		}
		return data[start:ends[row]]
	}
	apply := func(row int) error {
		keyNull := keyNulls != nil && (keyNulls[row>>6]>>(uint(row)&63))&1 != 0
		valNull := vals == nil || (valNulls != nil && (valNulls[row>>6]>>(uint(row)&63))&1 != 0)
		if keyNull {
			t.hasNull = true
			t.nullAgg.Count++
			if !valNull {
				v := vals[row]
				if t.nullAgg.ValCount == 0 {
					t.nullAgg.Sum = v
					t.nullAgg.Min = v
					t.nullAgg.Max = v
				} else {
					t.nullAgg.Sum += v
					if v < t.nullAgg.Min {
						t.nullAgg.Min = v
					}
					if v > t.nullAgg.Max {
						t.nullAgg.Max = v
					}
				}
				t.nullAgg.ValCount++
			}
			return nil
		}
		k := keyOf(row)
		if valNull {
			_, _, err := t.AddBytesKey(k)
			return err
		}
		v := vals[row]
		gid, inserted, err := t.findOrInsertGroup(k, true, v)
		if err != nil || inserted {
			return err
		}
		t.counts[gid]++
		if len(t.valCounts) == t.groups {
			if t.valCounts[gid] == 0 {
				t.sums[gid] = v
				if t.trackMM {
					t.mins[gid] = v
					t.maxs[gid] = v
				}
			} else {
				t.sums[gid] += v
				if t.trackMM {
					if v < t.mins[gid] {
						t.mins[gid] = v
					}
					if v > t.maxs[gid] {
						t.maxs[gid] = v
					}
				}
			}
			t.valCounts[gid]++
			return nil
		}
		t.sums[gid] += v
		if t.trackMM {
			if v < t.mins[gid] {
				t.mins[gid] = v
			}
			if v > t.maxs[gid] {
				t.maxs[gid] = v
			}
		}
		return nil
	}
	if sel != nil {
		for _, row := range sel {
			if err := apply(int(row)); err != nil {
				return err
			}
		}
		return nil
	}
	for row := range ends {
		if err := apply(row); err != nil {
			return err
		}
	}
	return nil
}

func (t *SwissBytesAgg) aggAt(gid uint32) SwissAgg {
	a := SwissAgg{
		Count:    t.counts[gid],
		ValCount: t.counts[gid],
		Sum:      t.sums[gid],
	}
	if len(t.valCounts) == t.groups {
		a.ValCount = t.valCounts[gid]
	}
	if t.trackMM && a.ValCount > 0 {
		a.Min = t.mins[gid]
		a.Max = t.maxs[gid]
	}
	return a
}

// LookupBytes returns the aggregate for key and whether key exists.
func (t *SwissBytesAgg) LookupBytes(key []byte) (SwissAgg, bool) {
	if t.cap == 0 {
		return SwissAgg{}, false
	}
	h := swissHashBytes(key, t.seed)
	h2 := byte(h & 0x7f)
	g := (h >> 7) & t.groupMask
	step := uint64(1)
	for {
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(t.ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				cand := base + (bits.TrailingZeros64(m0) >> 3)
				gid := t.slots[cand]
				if bytes.Equal(t.keyAt(gid), key) {
					return t.aggAt(gid), true
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				cand := base + 8 + (bits.TrailingZeros64(m1) >> 3)
				gid := t.slots[cand]
				if bytes.Equal(t.keyAt(gid), key) {
					return t.aggAt(gid), true
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				cand := base + bits.TrailingZeros16(matches)
				gid := t.slots[cand]
				if bytes.Equal(t.keyAt(gid), key) {
					return t.aggAt(gid), true
				}
			}
		}
		if swissHasEmpty(grp) {
			return SwissAgg{}, false
		}
		g = (g + step) & t.groupMask
		step++
	}
}

// LookupNull returns the NULL group's aggregate and whether any NULL key was seen.
func (t *SwissBytesAgg) LookupNull() (SwissAgg, bool) {
	if !t.hasNull {
		return SwissAgg{}, false
	}
	return t.nullAgg, true
}

// ForEachBytes visits every non-NULL group in dense insertion order.
// The key slice passed to fn aliases t's internal keyArena and is valid until
// the next Reset or grow.
func (t *SwissBytesAgg) ForEachBytes(fn func(key []byte, agg SwissAgg)) {
	for gid := uint32(0); gid < uint32(t.groups); gid++ {
		fn(t.keyAt(gid), t.aggAt(gid))
	}
}
