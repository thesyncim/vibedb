package query

import (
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
