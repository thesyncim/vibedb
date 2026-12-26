package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

// --- Pointer-free open-addressed PK hash table (noscan, 0 B/0 lookups) -------

type sotaPKEntry struct {
	pk   int64
	slot uint32
	tag  uint8 // 0=empty, 1=live, 2=tombstone
}

// sotaPKMap is a 100% pointer-free 16-byte/slot open-addressed hash table
// mapping int64 PKs to dense delta slot indices. LSNs live in parallel
// pointer-free slices (slotLSN for live entries, tombLSN for tombstones) so
// hot buffered lookups and inserts hit high cache density with zero Go maps.
type sotaPKMap struct {
	entries []sotaPKEntry
	mask    uint64
	live    int
	used    int // live + tombstones
	slotLSN []uint64
	tombLSN []uint64
}

func sotaHashPK(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (m *sotaPKMap) init(capHint int) {
	if capHint < 64 {
		capHint = 64
	}
	sz := 1
	for sz < capHint*2 {
		sz <<= 1
	}
	m.entries = make([]sotaPKEntry, sz)
	m.mask = uint64(sz - 1)
	m.live = 0
	m.used = 0
	m.slotLSN = m.slotLSN[:0]
	m.tombLSN = m.tombLSN[:0]
}

func (m *sotaPKMap) reset() {
	clear(m.entries)
	m.live = 0
	m.used = 0
	m.slotLSN = m.slotLSN[:0]
	m.tombLSN = m.tombLSN[:0]
}

func (m *sotaPKMap) grow() {
	old := m.entries
	newSz := len(old) * 2
	if m.live*4 < len(old) {
		newSz = len(old) // rehash in place size to reclaim tombstones
	}
	if newSz < 64 {
		newSz = 64
	}
	m.entries = make([]sotaPKEntry, newSz)
	m.mask = uint64(newSz - 1)
	m.live = 0
	m.used = 0
	m.tombLSN = m.tombLSN[:0]
	for i := range old {
		if old[i].tag == 1 {
			m.putNoLSNCheck(old[i].pk, old[i].slot)
		}
	}
}

func (m *sotaPKMap) putNoLSNCheck(pk int64, slot uint32) {
	idx := sotaHashPK(pk) & m.mask
	for {
		e := &m.entries[idx]
		if e.tag == 0 {
			*e = sotaPKEntry{pk: pk, slot: slot, tag: 1}
			m.live++
			m.used++
			return
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *sotaPKMap) recordSlotLSN(slot uint32, lsn uint64) {
	idx := int(slot)
	if idx == len(m.slotLSN) {
		m.slotLSN = append(m.slotLSN, lsn)
		return
	}
	if idx > len(m.slotLSN) {
		if cap(m.slotLSN) < idx+1 {
			ns := make([]uint64, idx+1, max(cap(m.slotLSN)*2, idx+1))
			copy(ns, m.slotLSN)
			m.slotLSN = ns
		} else {
			m.slotLSN = m.slotLSN[:idx+1]
		}
	}
	m.slotLSN[idx] = lsn
}

func (m *sotaPKMap) recordTombLSN(slot uint32, lsn uint64) uint32 {
	if slot != sotaDeltaEmpty && int(slot) < len(m.tombLSN) {
		m.tombLSN[slot] = lsn
		return slot
	}
	idx := uint32(len(m.tombLSN))
	m.tombLSN = append(m.tombLSN, lsn)
	return idx
}

func (m *sotaPKMap) entryLSN(e *sotaPKEntry) uint64 {
	if e.tag == 1 && int(e.slot) < len(m.slotLSN) {
		return m.slotLSN[e.slot]
	}
	if e.tag == 2 && e.slot != sotaDeltaEmpty && int(e.slot) < len(m.tombLSN) {
		return m.tombLSN[e.slot]
	}
	return 0
}

func (m *sotaPKMap) get(pk int64) (slot uint32, lsn uint64, ok bool) {
	if len(m.entries) == 0 {
		return 0, 0, false
	}
	idx := sotaHashPK(pk) & m.mask
	for {
		e := &m.entries[idx]
		if e.tag == 0 {
			return 0, 0, false
		}
		if e.tag == 1 && e.pk == pk {
			return e.slot, m.entryLSN(e), true
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *sotaPKMap) getAny(pk int64) (slot uint32, lsn uint64, tag uint8) {
	if len(m.entries) == 0 {
		return 0, 0, 0
	}
	idx := sotaHashPK(pk) & m.mask
	for {
		e := &m.entries[idx]
		if e.tag == 0 {
			return 0, 0, 0
		}
		if e.pk == pk {
			return e.slot, m.entryLSN(e), e.tag
		}
		idx = (idx + 1) & m.mask
	}
}

// probeForWrite ensures load-factor headroom and performs a single hash probe.
// Returned target is the live/tombstone entry matching pk, or the insertion
// index when tag == 0. No other mutation to m may occur before writing target.
func (m *sotaPKMap) probeForWrite(pk int64) (target int, slot uint32, lsn uint64, tag uint8) {
	if len(m.entries) == 0 {
		m.init(64)
	}
	if (m.used+1)*10 >= len(m.entries)*7 {
		m.grow()
	}
	idx := sotaHashPK(pk) & m.mask
	firstTomb := -1
	for {
		e := &m.entries[idx]
		if e.tag == 0 {
			if firstTomb >= 0 {
				return firstTomb, 0, 0, 0
			}
			return int(idx), 0, 0, 0
		}
		if e.pk == pk {
			return int(idx), e.slot, m.entryLSN(e), e.tag
		}
		if e.tag == 2 && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & m.mask
	}
}

// put inserts or updates pk (only if lsn >= existing.lsn). Returns (updated, wasNewLive).
func (m *sotaPKMap) put(pk int64, slot uint32, lsn uint64) (updated bool, added bool) {
	target, _, existingLSN, tag := m.probeForWrite(pk)
	if tag == 0 {
		if m.entries[target].tag == 0 {
			m.used++
		}
		m.entries[target] = sotaPKEntry{pk: pk, slot: slot, tag: 1}
		m.live++
		m.recordSlotLSN(slot, lsn)
		return true, true
	}
	if lsn < existingLSN {
		return false, false
	}
	wasLive := tag == 1
	m.entries[target].slot = slot
	m.entries[target].tag = 1
	m.recordSlotLSN(slot, lsn)
	if !wasLive {
		m.live++
		return true, true
	}
	return true, false
}

// delete marks pk as tombstoned in delta (only if lsn >= existing.lsn).
// Returns (applied, wasLiveInDelta).
func (m *sotaPKMap) delete(pk int64, lsn uint64) (applied bool, wasLive bool) {
	target, existingSlot, existingLSN, tag := m.probeForWrite(pk)
	if tag == 0 {
		if m.entries[target].tag == 0 {
			m.used++
		}
		tSlot := m.recordTombLSN(sotaDeltaEmpty, lsn)
		m.entries[target] = sotaPKEntry{pk: pk, slot: tSlot, tag: 2}
		return true, false
	}
	if lsn < existingLSN {
		return false, false
	}
	wasLive = tag == 1
	prevTomb := sotaDeltaEmpty
	if tag == 2 {
		prevTomb = existingSlot
	}
	tSlot := m.recordTombLSN(prevTomb, lsn)
	m.entries[target].slot = tSlot
	m.entries[target].tag = 2
	if wasLive {
		m.live--
	}
	return true, wasLive
}

// --- Flat pointer-free delta columnar tier -----------------------------------

type sotaStrSpan struct {
	off uint32
	len uint32
}

type sotaDelta struct {
	colKinds []storeio.VPK1ColKind
	colSlot  []int
	nInts    int
	nFloats  int
	nBools   int
	nStrs    int

	rows     int
	live     []bool
	ints     [][]int64
	intV     [][]bool
	floats   [][]float64
	floatV   [][]bool
	bools    [][]bool
	boolV    [][]bool
	strs     [][]sotaStrSpan
	strV     [][]bool
	strArena []byte

	// Tombstones and updates overlapping hot/cold tiers.
	pkIndex      sotaPKMap
	hasOverrides bool
	tombCount    int
}

func newSotaDelta(schema storeio.VPK1Schema) sotaDelta {
	d := sotaDelta{
		colKinds: make([]storeio.VPK1ColKind, len(schema.Cols)),
		colSlot:  make([]int, len(schema.Cols)),
	}
	for i, c := range schema.Cols {
		d.colKinds[i] = c.Kind
		switch c.Kind {
		case storeio.VPK1Int64:
			d.colSlot[i] = d.nInts
			d.nInts++
		case storeio.VPK1Float64:
			d.colSlot[i] = d.nFloats
			d.nFloats++
		case storeio.VPK1Bool:
			d.colSlot[i] = d.nBools
			d.nBools++
		case storeio.VPK1String:
			d.colSlot[i] = d.nStrs
			d.nStrs++
		}
	}
	d.ints = make([][]int64, d.nInts)
	d.intV = make([][]bool, d.nInts)
	d.floats = make([][]float64, d.nFloats)
	d.floatV = make([][]bool, d.nFloats)
	d.bools = make([][]bool, d.nBools)
	d.boolV = make([][]bool, d.nBools)
	d.strs = make([][]sotaStrSpan, d.nStrs)
	d.strV = make([][]bool, d.nStrs)
	d.pkIndex.init(1024)
	return d
}

func (d *sotaDelta) reset() {
	d.rows = 0
	d.live = d.live[:0]
	for i := range d.nInts {
		d.ints[i] = d.ints[i][:0]
		d.intV[i] = d.intV[i][:0]
	}
	for i := range d.nFloats {
		d.floats[i] = d.floats[i][:0]
		d.floatV[i] = d.floatV[i][:0]
	}
	for i := range d.nBools {
		d.bools[i] = d.bools[i][:0]
		d.boolV[i] = d.boolV[i][:0]
	}
	for i := range d.nStrs {
		d.strs[i] = d.strs[i][:0]
		d.strV[i] = d.strV[i][:0]
	}
	d.strArena = d.strArena[:0]
	d.pkIndex.reset()
	d.hasOverrides = false
	d.tombCount = 0
}

func (d *sotaDelta) appendRow(row *SOTARow) uint32 {
	slot := uint32(d.rows)
	d.rows++
	d.live = append(d.live, true)
	for c, kind := range d.colKinds {
		cs := d.colSlot[c]
		v := row.Valid[c]
		switch kind {
		case storeio.VPK1Int64:
			d.ints[cs] = append(d.ints[cs], row.Ints[c])
			d.intV[cs] = append(d.intV[cs], v)
		case storeio.VPK1Float64:
			d.floats[cs] = append(d.floats[cs], row.Floats[c])
			d.floatV[cs] = append(d.floatV[cs], v)
		case storeio.VPK1Bool:
			d.bools[cs] = append(d.bools[cs], row.Bools[c])
			d.boolV[cs] = append(d.boolV[cs], v)
		case storeio.VPK1String:
			var sp sotaStrSpan
			if v {
				src := row.StrBuf[row.StrOff[c] : row.StrOff[c]+row.StrLen[c]]
				sp.off = uint32(len(d.strArena))
				sp.len = uint32(len(src))
				d.strArena = append(d.strArena, src...)
			}
			d.strs[cs] = append(d.strs[cs], sp)
			d.strV[cs] = append(d.strV[cs], v)
		}
	}
	return slot
}

func (d *sotaDelta) overwriteRow(slot uint32, row *SOTARow) {
	idx := int(slot)
	d.live[idx] = true
	for c, kind := range d.colKinds {
		cs := d.colSlot[c]
		v := row.Valid[c]
		switch kind {
		case storeio.VPK1Int64:
			d.ints[cs][idx] = row.Ints[c]
			d.intV[cs][idx] = v
		case storeio.VPK1Float64:
			d.floats[cs][idx] = row.Floats[c]
			d.floatV[cs][idx] = v
		case storeio.VPK1Bool:
			d.bools[cs][idx] = row.Bools[c]
			d.boolV[cs][idx] = v
		case storeio.VPK1String:
			var sp sotaStrSpan
			if v {
				src := row.StrBuf[row.StrOff[c] : row.StrOff[c]+row.StrLen[c]]
				sp.off = uint32(len(d.strArena))
				sp.len = uint32(len(src))
				d.strArena = append(d.strArena, src...)
			}
			d.strs[cs][idx] = sp
			d.strV[cs][idx] = v
		}
	}
}

func (d *sotaDelta) readRowInto(slot uint32, dst *SOTARow) {
	idx := int(slot)
	dst.StrBuf = dst.StrBuf[:0]
	for c, kind := range d.colKinds {
		cs := d.colSlot[c]
		switch kind {
		case storeio.VPK1Int64:
			dst.Valid[c] = d.intV[cs][idx]
			dst.Ints[c] = d.ints[cs][idx]
		case storeio.VPK1Float64:
			dst.Valid[c] = d.floatV[cs][idx]
			dst.Floats[c] = d.floats[cs][idx]
		case storeio.VPK1Bool:
			dst.Valid[c] = d.boolV[cs][idx]
			dst.Bools[c] = d.bools[cs][idx]
		case storeio.VPK1String:
			v := d.strV[cs][idx]
			dst.Valid[c] = v
			if v {
				sp := d.strs[cs][idx]
				off := uint32(len(dst.StrBuf))
				dst.StrBuf = append(dst.StrBuf, d.strArena[sp.off:sp.off+sp.len]...)
				dst.StrOff[c] = off
				dst.StrLen[c] = sp.len
			}
		}
	}
}

// --- Cold VPK1 leaf + Manifest structures ------------------------------------
