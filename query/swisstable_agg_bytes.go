package query

import (
	"bytes"
)

// SwissBytesAgg is a 100% pointer-free (noscan) 16-way SwissTable for
// variable-length []byte, string, and composite GROUP BY / DISTINCT keys at
// 87.5% max load. Rehashes only rebuild ctrl + slots (5 B/slot); keyArena and
// dense per-group aggregate slabs never move.
type SwissBytesAgg struct {
	swissAggBase
	slots    []uint32 // dense group ID per occupied slot
	keyMeta  []uint32 // pairs [off, len] per group ID
	keyArena []byte   // contiguous raw key bytes (0 pointers!)
	groups   int
}

// NewSwissBytesAgg constructs an empty pointer-free SwissBytesAgg sized for
// capHint distinct groups without rehashing. avgKeyBytes hints initial keyArena
// capacity (defaults to 16 if <= 0).
func NewSwissBytesAgg(capHint, avgKeyBytes int, trackMinMax bool) *SwissBytesAgg {
	if avgKeyBytes <= 0 {
		avgKeyBytes = 16
	}
	t := &SwissBytesAgg{swissAggBase: swissAggBase{seed: swissDefaultSeed, trackMM: trackMinMax}}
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
	t.slots = make([]uint32, t.allocCtrl(groups))
}

// Len returns the number of distinct groups (including the NULL group if seen).
func (t *SwissBytesAgg) Len() int {
	if t.hasNull {
		return t.groups + 1
	}
	return t.groups
}

// BytesUsed returns the total backing slab memory in bytes (0 Go pointers).
func (t *SwissBytesAgg) BytesUsed() int {
	return len(t.ctrl) + (len(t.slots)+cap(t.keyMeta))*4 + cap(t.keyArena) +
		(cap(t.counts)+cap(t.valCounts)+cap(t.sums)+cap(t.mins)+cap(t.maxs))*8
}

// Reset clears all groups while retaining every backing slab for zero-alloc reuse.
func (t *SwissBytesAgg) Reset() {
	t.resetBase()
	t.keyMeta = t.keyMeta[:0]
	t.keyArena = t.keyArena[:0]
	t.counts = t.counts[:0]
	t.valCounts = t.valCounts[:0]
	t.sums = t.sums[:0]
	t.mins = t.mins[:0]
	t.maxs = t.maxs[:0]
	t.groups = 0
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
	t.allocIndex(max((t.cap/swissGroupWidth)*2, 1))
	for gid := range uint32(t.groups) {
		t.slots[t.insertEmpty(swissHashBytes(t.keyAt(gid), t.seed))] = gid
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
	t.setCtrl(empty, byte(h&0x7f))
	t.slots[empty] = gid
	t.keyArena = append(t.keyArena, key...)
	t.keyMeta = append(t.keyMeta, uint32(arenaOff), uint32(len(key)))
	t.counts = append(t.counts, 1)
	var v int64
	var vc uint64
	if hasVal {
		v, vc = val, 1
	}
	t.sums = append(t.sums, v)
	if t.trackMM {
		t.mins = append(t.mins, v)
		t.maxs = append(t.maxs, v)
	}
	if t.valCounts != nil && len(t.valCounts) == int(gid) {
		t.valCounts = append(t.valCounts, vc)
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

// AddBytes inserts or updates one non-NULL (key, val) observation.
func (t *SwissBytesAgg) AddBytes(key []byte, val int64) error {
	gid, inserted, err := t.findOrInsertGroup(key, true, val)
	if err != nil || inserted {
		return err
	}
	t.updateVal(int(gid), t.groups, val)
	return nil
}

func (t *SwissBytesAgg) addRow(key []byte, vals []int64, row int) error {
	if vals == nil {
		_, _, err := t.AddBytesKey(key)
		return err
	}
	return t.AddBytes(key, vals[row])
}

// AddBytesBatch aggregates a batch of byte-slice keys and optional vals (nil
// for COUNT(*)/DISTINCT), filtered by optional selection vector sel.
func (t *SwissBytesAgg) AddBytesBatch(keys [][]byte, vals []int64, sel []uint32) error {
	if sel != nil {
		for _, row := range sel {
			if err := t.addRow(keys[row], vals, int(row)); err != nil {
				return err
			}
		}
		return nil
	}
	for i, k := range keys {
		if err := t.addRow(k, vals, i); err != nil {
			return err
		}
	}
	return nil
}

// AddFlatBytesBatch aggregates packed pointer-free keys (data with cumulative
// ends offsets) and optional vals, filtered by optional selection vector sel.
func (t *SwissBytesAgg) AddFlatBytesBatch(data []byte, ends []uint32, vals []int64, sel []uint32) error {
	if sel != nil {
		for _, row := range sel {
			var start uint32
			if row > 0 {
				start = ends[row-1]
			}
			if err := t.addRow(data[start:ends[row]], vals, int(row)); err != nil {
				return err
			}
		}
		return nil
	}
	var start uint32
	for i, end := range ends {
		if err := t.addRow(data[start:end], vals, i); err != nil {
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
	return t.aggAt(int(t.slots[cand]), t.groups), true
}

// ForEachBytes visits every non-NULL group in dense insertion order.
// The key slice passed to fn aliases t's internal keyArena and is valid until
// the next Reset or grow.
func (t *SwissBytesAgg) ForEachBytes(fn func(key []byte, agg SwissAgg)) {
	for gid := range uint32(t.groups) {
		fn(t.keyAt(gid), t.aggAt(int(gid), t.groups))
	}
}
