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

// swissPackSWAR packs the high bit of each byte in m0/m1 into a 16-bit lane mask.
func swissPackSWAR(m0, m1 uint64) uint16 {
	b0 := ((m0 >> 7) * swissMaskMul) >> 56
	b1 := ((m1 >> 7) * swissMaskMul) >> 56
	return uint16(b0 | (b1 << 8))
}

// swissMatchH2SWAR matches byte h2 across 16 control bytes using borrow-free
// 64-bit SWAR (exact for all byte values 0x00..0xFF). Bit i of the returned
// mask is 1 iff ctrl[i] == h2.
func swissMatchH2SWAR(ctrl *[16]byte, h2 byte) uint16 {
	return swissPackSWAR(swissMatchH2Sparse(ctrl, h2))
}

// swissMatchEmptySWAR reports empty slots (ctrl[i] == 0x80) across 16 bytes.
// Full slots always store h2 in [0x00, 0x7f], so only empty slots set bit 7.
func swissMatchEmptySWAR(ctrl *[16]byte) uint16 {
	m0 := binary.LittleEndian.Uint64(ctrl[0:8]) & swissSWARHighs
	m1 := binary.LittleEndian.Uint64(ctrl[8:16]) & swissSWARHighs
	return swissPackSWAR(m0, m1)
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

// swissAggBase holds the pointer-free control bytes, aggregate slabs, and NULL
// group shared by SwissInt64Agg and SwissBytesAgg.
type swissAggBase struct {
	ctrl      []byte // len = cap + 16 (mirror tail)
	counts    []uint64
	valCounts []uint64 // lazily allocated only when Nullable APIs are used
	sums      []int64
	mins      []int64
	maxs      []int64

	cap       int
	groupMask uint64
	maxLoad   int
	seed      uint64
	hasNull   bool
	nullAgg   SwissAgg
	trackMM   bool
}

func (b *swissAggBase) allocCtrl(groups int) int {
	c := groups * swissGroupWidth
	ctrl := make([]byte, c+swissGroupWidth)
	fillSwissCtrlEmpty(ctrl)
	b.ctrl = ctrl
	b.cap = c
	b.groupMask = uint64(groups - 1)
	b.maxLoad = (c * swissMaxLoadNum) / swissMaxLoadDen
	return c
}

func (b *swissAggBase) setCtrl(idx int, h2 byte) {
	b.ctrl[idx] = h2
	if idx < swissGroupWidth {
		b.ctrl[b.cap+idx] = h2
	}
}

func (b *swissAggBase) insertEmpty(h uint64) int {
	h2 := byte(h & 0x7f)
	g := (h >> 7) & b.groupMask
	for step := uint64(1); ; step++ {
		base := int(g * swissGroupWidth)
		if lane, ok := swissFirstEmpty((*[16]byte)(b.ctrl[base:])); ok {
			idx := base + lane
			b.setCtrl(idx, h2)
			return idx
		}
		g = (g + step) & b.groupMask
	}
}

// SetSeed configures the hash seed. Must be called when empty.
func (b *swissAggBase) SetSeed(seed uint64) { b.seed = seed }

// LookupNull returns the NULL group's aggregate and whether any NULL key was seen.
func (b *swissAggBase) LookupNull() (SwissAgg, bool) {
	if !b.hasNull {
		return SwissAgg{}, false
	}
	return b.nullAgg, true
}

func (b *swissAggBase) resetBase() {
	fillSwissCtrlEmpty(b.ctrl)
	b.hasNull = false
	b.nullAgg = SwissAgg{}
}

func (b *swissAggBase) aggAt(idx, vcLen int) SwissAgg {
	a := SwissAgg{Count: b.counts[idx], ValCount: b.counts[idx], Sum: b.sums[idx]}
	if len(b.valCounts) == vcLen {
		a.ValCount = b.valCounts[idx]
	}
	if b.trackMM && a.ValCount > 0 {
		a.Min, a.Max = b.mins[idx], b.maxs[idx]
	}
	return a
}

func (b *swissAggBase) updateVal(idx, vcLen int, val int64) {
	b.counts[idx]++
	hasVC := len(b.valCounts) == vcLen
	if hasVC && b.valCounts[idx] == 0 {
		b.sums[idx] = val
		if b.trackMM {
			b.mins[idx], b.maxs[idx] = val, val
		}
		b.valCounts[idx] = 1
		return
	}
	if hasVC {
		b.valCounts[idx]++
	}
	b.sums[idx] += val
	if b.trackMM {
		b.mins[idx] = min(b.mins[idx], val)
		b.maxs[idx] = max(b.maxs[idx], val)
	}
}

// SwissInt64Agg is a 100% pointer-free (noscan) 16-way SwissTable for
// high-cardinality int64 GROUP BY and DISTINCT aggregation at 87.5% max load.
// Every backing slice contains only primitive values, so the Go GC never scans
// the table even at hundreds of thousands of groups.
type SwissInt64Agg struct {
	swissAggBase
	keys        []int64
	len         int
	hyperArena  *HyperAggArena
	hyperGroups []HyperAggGroup
	hyperMode   bool
}

// NewSwissInt64Agg constructs an empty pointer-free SwissInt64Agg sized for
// capHint distinct groups without rehashing. If trackMinMax is false, mins and
// maxs slabs are not allocated to minimize memory usage.
func NewSwissInt64Agg(capHint int, trackMinMax bool) *SwissInt64Agg {
	t := &SwissInt64Agg{swissAggBase: swissAggBase{seed: swissDefaultSeed, trackMM: trackMinMax}}
	t.alloc(swissGroupCountForCapHint(capHint))
	return t
}

func (t *SwissInt64Agg) alloc(groups int) {
	c := t.allocCtrl(groups)
	t.keys = make([]int64, c)
	t.counts = make([]uint64, c)
	t.sums = make([]int64, c)
	if t.trackMM {
		t.mins, t.maxs = make([]int64, c), make([]int64, c)
	} else {
		t.mins, t.maxs = nil, nil
	}
	t.valCounts = nil
	t.len = 0
}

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
	return len(t.ctrl) + (len(t.keys)+len(t.counts)+len(t.sums)+len(t.mins)+len(t.maxs)+len(t.valCounts))*8
}

// Reset clears all groups while retaining every backing slab for zero-alloc reuse.
func (t *SwissInt64Agg) Reset() {
	t.resetBase()
	t.len = 0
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
	if need := swissGroupCountForCapHint(len(groups)); t.cap/swissGroupWidth < need {
		t.alloc(need)
	} else {
		fillSwissCtrlEmpty(t.ctrl)
		t.len = 0
	}
	for _, gr := range groups {
		idx := t.insertEmpty(swissHashInt64(gr.Key, t.seed))
		t.keys[idx], t.counts[idx], t.sums[idx] = gr.Key, gr.Count, gr.Sum
		if t.trackMM {
			t.mins[idx], t.maxs[idx] = gr.Min, gr.Max
		}
		t.len++
	}
	t.hyperGroups = t.hyperGroups[:0]
}

func (t *SwissInt64Agg) ensureValCounts() {
	if len(t.valCounts) == t.cap {
		return
	}
	vc := make([]uint64, t.cap)
	for i := range t.cap {
		if t.ctrl[i] != swissCtrlEmpty {
			vc[i] = t.counts[i]
		}
	}
	t.valCounts = vc
}

func (t *SwissInt64Agg) grow() {
	oldCtrl, oldKeys, oldCounts, oldVC := t.ctrl, t.keys, t.counts, t.valCounts
	oldSums, oldMins, oldMaxs, oldCap := t.sums, t.mins, t.maxs, t.cap
	hadVC := len(oldVC) == oldCap
	t.alloc(max((oldCap/swissGroupWidth)*2, 1))
	if hadVC {
		t.valCounts = make([]uint64, t.cap)
	}
	for i := range oldCap {
		if oldCtrl[i] == swissCtrlEmpty {
			continue
		}
		idx := t.insertEmpty(swissHashInt64(oldKeys[i], t.seed))
		t.keys[idx], t.counts[idx], t.sums[idx] = oldKeys[i], oldCounts[i], oldSums[i]
		if t.trackMM {
			t.mins[idx], t.maxs[idx] = oldMins[i], oldMaxs[i]
		}
		if hadVC {
			t.valCounts[idx] = oldVC[i]
		}
		t.len++
	}
}

// swissProbe probes ctrl for a matching h2 slot starting at h. On a hit, it
// returns (cand, -1, true). On a miss where insert is true, it returns
// (-1, emptySlot, false) with the first empty slot found along the probe chain;
// if insert is false, it stops at the first group containing an empty lane.
func swissProbe(ctrl []byte, groupMask, h uint64, insert bool, match func(cand int) bool) (cand, empty int, found bool) {
	h2 := byte(h & 0x7f)
	g := (h >> 7) & groupMask
	step := uint64(1)
	for {
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				c := base + (bits.TrailingZeros64(m0) >> 3)
				if match(c) {
					return c, -1, true
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				c := base + 8 + (bits.TrailingZeros64(m1) >> 3)
				if match(c) {
					return c, -1, true
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				c := base + bits.TrailingZeros16(matches)
				if match(c) {
					return c, -1, true
				}
			}
		}
		if insert {
			if lane, ok := swissFirstEmpty(grp); ok {
				return -1, base + lane, false
			}
		} else if swissHasEmpty(grp) {
			return -1, -1, false
		}
		g = (g + step) & groupMask
		step++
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
	cand, empty, found := swissProbe(t.ctrl, t.groupMask, h, true, func(c int) bool {
		return t.keys[c] == k
	})
	if found {
		return cand, false
	}
	if t.len >= t.maxLoad {
		t.grow()
		return t.findOrInsertSlot(k)
	}
	t.setCtrl(empty, byte(h&0x7f))
	t.keys[empty] = k
	t.len++
	return empty, true
}

// AddInt64Key inserts key if absent (for DISTINCT / COUNT(*)) and increments
// its row count. Returns true if key created a new group.
func (t *SwissInt64Agg) AddInt64Key(key int64) bool {
	idx, inserted := t.findOrInsertSlot(key)
	if !inserted {
		t.counts[idx]++
		return false
	}
	t.counts[idx], t.sums[idx] = 1, 0
	if t.trackMM {
		t.mins[idx], t.maxs[idx] = 0, 0
	}
	if len(t.valCounts) == t.cap {
		t.valCounts[idx] = 0
	}
	return true
}

// AddInt64 inserts or updates one non-NULL (key, val) observation.
func (t *SwissInt64Agg) AddInt64(key, val int64) {
	idx, inserted := t.findOrInsertSlot(key)
	if !inserted {
		t.updateVal(idx, t.cap, val)
		return
	}
	t.counts[idx], t.sums[idx] = 1, val
	if t.trackMM {
		t.mins[idx], t.maxs[idx] = val, val
	}
	if len(t.valCounts) == t.cap {
		t.valCounts[idx] = 1
	}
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
	cand, _, found := swissProbe(t.ctrl, t.groupMask, h, false, func(c int) bool {
		return t.keys[c] == key
	})
	if !found {
		return SwissAgg{}, false
	}
	return t.aggAt(cand, t.cap), true
}

// ForEachInt64 visits every non-NULL group.
func (t *SwissInt64Agg) ForEachInt64(fn func(key int64, agg SwissAgg)) {
	if t.hyperMode {
		for _, gr := range t.hyperGroups {
			a := SwissAgg{Count: gr.Count, ValCount: gr.Count, Sum: gr.Sum}
			if t.trackMM && gr.Count > 0 {
				a.Min, a.Max = gr.Min, gr.Max
			}
			fn(gr.Key, a)
		}
		return
	}
	for i := range t.cap {
		if t.ctrl[i] != swissCtrlEmpty {
			fn(t.keys[i], t.aggAt(i, t.cap))
		}
	}
}
