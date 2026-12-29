package query

import (
	"bytes"
)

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
	cand, empty, found := swissProbe(t.ctrl, t.groupMask, h, true, func(c int) bool {
		return bytes.Equal(t.keyAt(t.slots[c]), key)
	})
	if found {
		return t.slots[cand], false, nil
	}
	if t.groups >= t.maxLoad {
		t.growIndex()
		return t.findOrInsertGroup(key, hasVal, val)
	}
	arenaOff := len(t.keyArena)
	if uint64(arenaOff)+uint64(len(key)) > uint64(^uint32(0)) {
		return 0, false, ErrSwissKeyArenaFull
	}
	gid = uint32(t.groups)
	h2 := byte(h & 0x7f)
	t.ctrl[empty] = h2
	if empty < swissGroupWidth {
		t.ctrl[t.cap+empty] = h2
	}
	t.slots[empty] = gid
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

func (t *SwissBytesAgg) updateGroupVal(gid uint32, val int64) {
	t.counts[gid]++
	hasVC := len(t.valCounts) == t.groups
	if hasVC && t.valCounts[gid] == 0 {
		t.sums[gid] = val
		if t.trackMM {
			t.mins[gid] = val
			t.maxs[gid] = val
		}
		t.valCounts[gid] = 1
		return
	}
	if hasVC {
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
}

// AddBytes inserts or updates one non-NULL (key, val) observation.
func (t *SwissBytesAgg) AddBytes(key []byte, val int64) error {
	gid, inserted, err := t.findOrInsertGroup(key, true, val)
	if err != nil || inserted {
		return err
	}
	t.updateGroupVal(gid, val)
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
	apply := func(row int) error {
		valNull := vals == nil || swissRowIsNull(valNulls, row)
		if swissRowIsNull(keyNulls, row) {
			swissAddNullAgg(&t.hasNull, &t.nullAgg, vals, row, valNull)
			return nil
		}
		var start uint32
		if row > 0 {
			start = ends[row-1]
		}
		k := data[start:ends[row]]
		if valNull {
			_, _, err := t.AddBytesKey(k)
			return err
		}
		return t.AddBytes(k, vals[row])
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
	cand, _, found := swissProbe(t.ctrl, t.groupMask, h, false, func(c int) bool {
		return bytes.Equal(t.keyAt(t.slots[c]), key)
	})
	if !found {
		return SwissAgg{}, false
	}
	return t.aggAt(t.slots[cand]), true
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
