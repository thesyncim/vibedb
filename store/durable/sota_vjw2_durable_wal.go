package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

const (
	sotaManifestName = "MANIFEST.sota"
	sotaWALName      = "wal.vjw2"
	sotaLeafPrefix   = "leaf-"
	sotaLeafSuffix   = ".vpk1"

	sotaManifestMagic0 = 'S'
	sotaManifestMagic1 = 'M'
	sotaManifestMagic2 = 'F'
	sotaManifestMagic3 = '1'
	sotaManifestVer    = 1
	sotaManifestHdrLen = 40
	sotaManifestEntLen = 40
	sotaManifestCRCLen = 4

	// SOTAMaxCols mirrors storeio's VPK1 maximum column count.
	SOTAMaxCols = 64

	// DefaultSOTAWALBufBytes is the buffered WAL batching ring capacity (4 MiB).
	DefaultSOTAWALBufBytes = 4 << 20
	// DefaultSOTAMaxLeafRows bounds each immutable VPK1 leaf file (64K rows).
	DefaultSOTAMaxLeafRows = 65536

	sotaDeltaEmpty uint32 = 0xFFFFFFFF
)

var (
	// ErrSOTAInvalidSchema is returned when a schema violates SOTAEngine rules
	// (empty, >64 columns, or column 0 not VPK1Int64).
	ErrSOTAInvalidSchema = errors.New("durable: invalid sota columnar schema")
	// ErrSOTAManifestCorrupt is returned when MANIFEST.sota fails magic,
	// version, bounds, CRC32C, or leaf ordering validation.
	ErrSOTAManifestCorrupt = errors.New("durable: corrupt sota checkpoint manifest")
	// ErrSOTASchemaMismatch is returned when reopening with a different schema.
	ErrSOTASchemaMismatch = errors.New("durable: sota schema hash mismatch")
	// ErrSOTAClosed is returned on operations after Close.
	ErrSOTAClosed = errors.New("durable: sota engine closed")
)

// SOTASyncMode selects WAL durability semantics.
type SOTASyncMode uint8

const (
	// SOTASyncBuffered buffers binary VJW2 frames in a 1 MiB sequential write
	// ring and flushes to the OS page cache without per-write fsync (>2-5M ops/s).
	// Call Flush or Checkpoint for durability barriers.
	SOTASyncBuffered SOTASyncMode = iota
	// SOTASyncStrict routes writes through VJW2GroupWAL with filesystemSync
	// (fsync / fdatasync) group commit (>7.5k-60k+ 64-writer TPS).
	SOTASyncStrict
	// SOTASyncPowerSafe routes writes through VJW2GroupWAL with dataSync
	// (F_FULLFSYNC on Darwin, fsync on Linux) group commit.
	SOTASyncPowerSafe
)

// SOTAEngineOptions configures OpenSOTAEngine.
type SOTAEngineOptions struct {
	Dir                    string
	Schema                 storeio.VPK1Schema
	SyncMode               SOTASyncMode
	WALBufBytes            int
	MaxLeafRows            int
	WALRingBytes           int
	WALMaxSlots            int
	KeepHotAfterCheckpoint bool // default true when unset via OpenSOTAEngine defaults
	disableDefaultKeepHot  bool
}

// SOTARow is a reusable, stack-allocatable typed row container for zero-JSON
// writes and 0 B/0 allocs warm point reads.
type SOTARow struct {
	Ints   [SOTAMaxCols]int64
	Floats [SOTAMaxCols]float64
	Bools  [SOTAMaxCols]bool
	Valid  [SOTAMaxCols]bool
	StrOff [SOTAMaxCols]uint32
	StrLen [SOTAMaxCols]uint32
	StrBuf []byte
}

// Reset clears row validity flags and reuses StrBuf capacity.
func (r *SOTARow) Reset() {
	clear(r.Valid[:])
	r.StrBuf = r.StrBuf[:0]
}

// SetInt64 sets an int64 column value on r.
func (r *SOTARow) SetInt64(col int, v int64) {
	r.Ints[col] = v
	r.Valid[col] = true
}

// SetFloat64 sets a float64 column value on r.
func (r *SOTARow) SetFloat64(col int, v float64) {
	r.Floats[col] = v
	r.Valid[col] = true
}

// SetBool sets a boolean column value on r.
func (r *SOTARow) SetBool(col int, v bool) {
	r.Bools[col] = v
	r.Valid[col] = true
}

// SetString sets a string/bytes column value on r without escaping or JSON.
func (r *SOTARow) SetString(col int, v []byte) {
	off := uint32(len(r.StrBuf))
	r.StrBuf = append(r.StrBuf, v...)
	r.StrOff[col] = off
	r.StrLen[col] = uint32(len(v))
	r.Valid[col] = true
}

// StringBytes returns the zero-copy byte slice stored in col (valid until next Reset/read).
func (r *SOTARow) StringBytes(col int) []byte {
	if !r.Valid[col] {
		return nil
	}
	s := r.StrOff[col]
	return r.StrBuf[s : s+r.StrLen[col]]
}

// SOTAEngineStats reports storage and durability telemetry.
type SOTAEngineStats struct {
	LiveRows      uint64
	HotRows       uint64
	DeltaRows     uint64
	ColdRows      uint64
	ColdLeaves    int
	LeafBytes     int64
	WALBytes      int64
	ManifestBytes int64
	TotalDisk     int64
	CheckpointLSN uint64
	NextLSN       uint64
	WALSyncs      uint64
}

// --- Pointer-free open-addressed PK hash table (noscan, 0 B/0 lookups) -------

type sotaPKEntry struct {
	pk   int64
	slot uint32
	tag  uint8 // 0=empty, 1=live, 2=tombstone
}

// sotaPKMap is a 100% pointer-free 16-byte/slot open-addressed hash table
// mapping int64 PKs to dense delta slot indices. LSNs live in a parallel slice
// indexed by slot (tombstone LSNs tracked separately) so hot buffered lookups
// and inserts hit 2x better cache density.
type sotaPKMap struct {
	entries  []sotaPKEntry
	mask     uint64
	live     int
	used     int // live + tombstones
	slotLSN  []uint64
	tombLSNs map[int64]uint64 // only allocated if out-of-order strict delete occurs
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
	if m.tombLSNs != nil {
		clear(m.tombLSNs)
	}
}

func (m *sotaPKMap) reset() {
	clear(m.entries)
	m.live = 0
	m.used = 0
	m.slotLSN = m.slotLSN[:0]
	if m.tombLSNs != nil {
		clear(m.tombLSNs)
	}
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
		need := idx + 1 - len(m.slotLSN)
		if cap(m.slotLSN) < idx+1 {
			ns := make([]uint64, idx+1, max(cap(m.slotLSN)*2, idx+1))
			copy(ns, m.slotLSN)
			m.slotLSN = ns
		} else {
			m.slotLSN = m.slotLSN[:idx+1]
		}
		_ = need
	}
	m.slotLSN[idx] = lsn
}

func (m *sotaPKMap) entryLSN(e *sotaPKEntry) uint64 {
	if e.tag == 1 && int(e.slot) < len(m.slotLSN) {
		return m.slotLSN[e.slot]
	}
	if e.tag == 2 && m.tombLSNs != nil {
		return m.tombLSNs[e.pk]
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

// put inserts or updates pk (only if lsn >= existing.lsn). Returns (updated, wasNewLive).
func (m *sotaPKMap) put(pk int64, slot uint32, lsn uint64) (updated bool, added bool) {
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
			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
				m.entries[target] = sotaPKEntry{pk: pk, slot: slot, tag: 1}
				m.live++
			} else {
				m.entries[target] = sotaPKEntry{pk: pk, slot: slot, tag: 1}
				m.live++
				m.used++
			}
			m.recordSlotLSN(slot, lsn)
			return true, true
		}
		if e.pk == pk {
			if lsn < m.entryLSN(e) {
				return false, false
			}
			wasLive := e.tag == 1
			e.slot = slot
			e.tag = 1
			m.recordSlotLSN(slot, lsn)
			if !wasLive {
				m.live++
				if m.tombLSNs != nil {
					delete(m.tombLSNs, pk)
				}
				return true, true
			}
			return true, false
		}
		if e.tag == 2 && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & m.mask
	}
}

// delete marks pk as tombstoned in delta (only if lsn >= existing.lsn).
// Returns (applied, wasLiveInDelta).
func (m *sotaPKMap) delete(pk int64, lsn uint64) (applied bool, wasLive bool) {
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
			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
			} else {
				m.used++
			}
			m.entries[target] = sotaPKEntry{pk: pk, slot: sotaDeltaEmpty, tag: 2}
			if m.tombLSNs == nil {
				m.tombLSNs = make(map[int64]uint64, 16)
			}
			m.tombLSNs[pk] = lsn
			return true, false
		}
		if e.pk == pk {
			if lsn < m.entryLSN(e) {
				return false, false
			}
			wasLive = e.tag == 1
			e.slot = sotaDeltaEmpty
			e.tag = 2
			if m.tombLSNs == nil {
				m.tombLSNs = make(map[int64]uint64, 16)
			}
			m.tombLSNs[pk] = lsn
			if wasLive {
				m.live--
			}
			return true, wasLive
		}
		if e.tag == 2 && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & m.mask
	}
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

type sotaManifestLeaf struct {
	seq      uint64
	minPK    int64
	maxPK    int64
	rows     uint32
	fileSize uint32
	fileCRC  uint32
}

type sotaManifest struct {
	schemaHash    uint64
	checkpointLSN uint64
	nextLeafSeq   uint64
	leaves        []sotaManifestLeaf
}

type sotaVPK1Leaf struct {
	meta sotaManifestLeaf
	raw  []byte
	view storeio.VPK1View
}

func encodeSOTAManifest(m *sotaManifest) []byte {
	total := sotaManifestHdrLen + len(m.leaves)*sotaManifestEntLen + sotaManifestCRCLen
	buf := make([]byte, total)
	buf[0], buf[1], buf[2], buf[3] = sotaManifestMagic0, sotaManifestMagic1, sotaManifestMagic2, sotaManifestMagic3
	buf[4] = sotaManifestVer
	binary.LittleEndian.PutUint64(buf[8:16], m.schemaHash)
	binary.LittleEndian.PutUint64(buf[16:24], m.checkpointLSN)
	binary.LittleEndian.PutUint64(buf[24:32], m.nextLeafSeq)
	binary.LittleEndian.PutUint32(buf[32:36], uint32(len(m.leaves)))
	pos := sotaManifestHdrLen
	for i := range m.leaves {
		l := &m.leaves[i]
		binary.LittleEndian.PutUint64(buf[pos:pos+8], l.seq)
		binary.LittleEndian.PutUint64(buf[pos+8:pos+16], uint64(l.minPK))
		binary.LittleEndian.PutUint64(buf[pos+16:pos+24], uint64(l.maxPK))
		binary.LittleEndian.PutUint32(buf[pos+24:pos+28], l.rows)
		binary.LittleEndian.PutUint32(buf[pos+28:pos+32], l.fileSize)
		binary.LittleEndian.PutUint32(buf[pos+32:pos+36], l.fileCRC)
		pos += sotaManifestEntLen
	}
	crc := storeio.PageChecksum(buf[:pos])
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return buf
}

func decodeSOTAManifest(raw []byte, expectedSchemaHash uint64) (sotaManifest, error) {
	var m sotaManifest
	if len(raw) < sotaManifestHdrLen+sotaManifestCRCLen {
		return m, ErrSOTAManifestCorrupt
	}
	if raw[0] != sotaManifestMagic0 || raw[1] != sotaManifestMagic1 || raw[2] != sotaManifestMagic2 || raw[3] != sotaManifestMagic3 {
		return m, ErrSOTAManifestCorrupt
	}
	if raw[4] != sotaManifestVer || raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return m, ErrSOTAManifestCorrupt
	}
	schemaHash := binary.LittleEndian.Uint64(raw[8:16])
	ckptLSN := binary.LittleEndian.Uint64(raw[16:24])
	nextSeq := binary.LittleEndian.Uint64(raw[24:32])
	leafCount := int(binary.LittleEndian.Uint32(raw[32:36]))
	reserved := binary.LittleEndian.Uint32(raw[36:40])
	if reserved != 0 || leafCount < 0 {
		return m, ErrSOTAManifestCorrupt
	}
	wantLen := uint64(sotaManifestHdrLen) + uint64(leafCount)*uint64(sotaManifestEntLen) + uint64(sotaManifestCRCLen)
	if wantLen != uint64(len(raw)) {
		return m, ErrSOTAManifestCorrupt
	}
	end := len(raw) - sotaManifestCRCLen
	if storeio.PageChecksum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return m, ErrSOTAManifestCorrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return m, ErrSOTASchemaMismatch
	}
	leaves := make([]sotaManifestLeaf, leafCount)
	pos := sotaManifestHdrLen
	for i := range leafCount {
		l := sotaManifestLeaf{
			seq:      binary.LittleEndian.Uint64(raw[pos : pos+8]),
			minPK:    int64(binary.LittleEndian.Uint64(raw[pos+8 : pos+16])),
			maxPK:    int64(binary.LittleEndian.Uint64(raw[pos+16 : pos+24])),
			rows:     binary.LittleEndian.Uint32(raw[pos+24 : pos+28]),
			fileSize: binary.LittleEndian.Uint32(raw[pos+28 : pos+32]),
			fileCRC:  binary.LittleEndian.Uint32(raw[pos+32 : pos+36]),
		}
		if l.rows == 0 || l.minPK > l.maxPK {
			return m, ErrSOTAManifestCorrupt
		}
		if i > 0 && l.minPK <= leaves[i-1].maxPK {
			return m, ErrSOTAManifestCorrupt
		}
		leaves[i] = l
		pos += sotaManifestEntLen
	}
	m = sotaManifest{
		schemaHash:    schemaHash,
		checkpointLSN: ckptLSN,
		nextLeafSeq:   nextSeq,
		leaves:        leaves,
	}
	return m, nil
}

// --- Binary Zero-JSON WAL Payload Codec --------------------------------------

func encodeSOTARowPayloadInto(dst []byte, schema storeio.VPK1Schema, row *SOTARow) []byte {
	colCount := len(schema.Cols)
	nullBytes := (colCount + 7) >> 3
	start := len(dst)
	if cap(dst)-start < nullBytes {
		nd := make([]byte, start+nullBytes, max(cap(dst)*2, start+nullBytes+64))
		copy(nd, dst)
		dst = nd
	} else {
		dst = dst[:start+nullBytes]
	}
	bmp := dst[start : start+nullBytes]
	clear(bmp)
	for c := 1; c < colCount; c++ {
		if row.Valid[c] {
			bmp[c>>3] |= 1 << uint(c&7)
		}
	}
	for c := 1; c < colCount; c++ {
		if !row.Valid[c] {
			continue
		}
		switch schema.Cols[c].Kind {
		case storeio.VPK1Int64:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(row.Ints[c]))
		case storeio.VPK1Float64:
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(row.Floats[c]))
		case storeio.VPK1Bool:
			if row.Bools[c] {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case storeio.VPK1String:
			var varBuf [binary.MaxVarintLen64]byte
			n := binary.PutUvarint(varBuf[:], uint64(row.StrLen[c]))
			dst = append(dst, varBuf[:n]...)
			s := row.StrOff[c]
			dst = append(dst, row.StrBuf[s:s+row.StrLen[c]]...)
		}
	}
	return dst
}

func decodeSOTARowPayloadInto(dst *SOTARow, schema storeio.VPK1Schema, key, val []byte) error {
	if len(key) != 8 {
		return storeio.ErrVJW2Corrupt
	}
	pk := int64(binary.LittleEndian.Uint64(key))
	colCount := len(schema.Cols)
	nullBytes := (colCount + 7) >> 3
	if len(val) < nullBytes {
		return storeio.ErrVJW2Corrupt
	}
	bmp := val[:nullBytes]
	pos := nullBytes

	dst.Reset()
	dst.Ints[0] = pk
	dst.Valid[0] = true

	for c := 1; c < colCount; c++ {
		if bmp[c>>3]&(1<<uint(c&7)) == 0 {
			continue
		}
		switch schema.Cols[c].Kind {
		case storeio.VPK1Int64:
			if pos+8 > len(val) {
				return storeio.ErrVJW2Corrupt
			}
			dst.Ints[c] = int64(binary.LittleEndian.Uint64(val[pos : pos+8]))
			dst.Valid[c] = true
			pos += 8
		case storeio.VPK1Float64:
			if pos+8 > len(val) {
				return storeio.ErrVJW2Corrupt
			}
			dst.Floats[c] = math.Float64frombits(binary.LittleEndian.Uint64(val[pos : pos+8]))
			dst.Valid[c] = true
			pos += 8
		case storeio.VPK1Bool:
			if pos+1 > len(val) {
				return storeio.ErrVJW2Corrupt
			}
			dst.Bools[c] = val[pos] != 0
			dst.Valid[c] = true
			pos++
		case storeio.VPK1String:
			sLen, n := binary.Uvarint(val[pos:])
			if n <= 0 || sLen > uint64(len(val)-pos-n) {
				return storeio.ErrVJW2Corrupt
			}
			pos += n
			off := uint32(len(dst.StrBuf))
			dst.StrBuf = append(dst.StrBuf, val[pos:pos+int(sLen)]...)
			dst.StrOff[c] = off
			dst.StrLen[c] = uint32(sLen)
			dst.Valid[c] = true
			pos += int(sLen)
		}
	}
	if pos != len(val) {
		return storeio.ErrVJW2Corrupt
	}
	return nil
}

func validateSOTASchema(schema storeio.VPK1Schema) error {
	if len(schema.Cols) == 0 || len(schema.Cols) > SOTAMaxCols {
		return ErrSOTAInvalidSchema
	}
	if schema.Cols[0].Kind != storeio.VPK1Int64 {
		return ErrSOTAInvalidSchema
	}
	for _, c := range schema.Cols {
		if c.Name == "" {
			return ErrSOTAInvalidSchema
		}
		switch c.Kind {
		case storeio.VPK1Int64, storeio.VPK1Float64, storeio.VPK1Bool, storeio.VPK1String:
		default:
			return ErrSOTAInvalidSchema
		}
	}
	return nil
}

func toInMemSchema(schema storeio.VPK1Schema) store.InMemSchema {
	cols := make([]store.InMemColSpec, len(schema.Cols))
	for i, c := range schema.Cols {
		var k store.InMemColKind
		switch c.Kind {
		case storeio.VPK1Int64:
			k = store.InMemColInt64
		case storeio.VPK1Float64:
			k = store.InMemColFloat64
		case storeio.VPK1Bool:
			k = store.InMemColBool
		case storeio.VPK1String:
			k = store.InMemColDictString
		}
		cols[i] = store.InMemColSpec{Name: c.Name, Kind: k}
	}
	return store.InMemSchema{Cols: cols, PKCol: 0}
}

// --- SOTAEngine --------------------------------------------------------------

// SOTAEngine unifies:
//   - Zero-JSON binary VJW2GroupWAL (buffered 1 MiB sequential ring OR lock-free
//     dual-buffer fsync / F_FULLFSYNC group commit),
//   - Wait-free InMemColumnarTable hot tier (1024-row micro-stripes + SWAR
//     SwissTable PK index) with an O(1) flat pointer-free delta tier, and
//   - Immutable CRC32C-authenticated VPK1 binary leaf files with atomic
//     MANIFEST.sota checkpointing and fail-closed crash recovery.
type SOTAEngine struct {
	dir        string
	schema     storeio.VPK1Schema
	schemaHash uint64
	syncMode   SOTASyncMode
	maxLeaf    int
	keepHot    bool

	mu     sync.RWMutex
	closed bool

	// WAL state (only one of walBuf / groupWAL is active depending on syncMode).
	walFile   *os.File
	walBuf    []byte
	walBufPos int
	walBytes  int64
	groupWAL  *storeio.VJW2GroupWAL

	nextLSN       atomic.Uint64
	maxAppliedLSN uint64
	checkpointLSN uint64
	nextLeafSeq   uint64

	// Hot immutable snapshot (wait-free fast path when !deltaDirty).
	hot            *store.InMemColumnarTable
	hotFast        atomic.Pointer[sotaHotFast]
	hotMergedDelta bool // true when hot already includes post-checkpoint delta rows
	hasHotRows     atomic.Bool
	deltaDirty     atomic.Bool

	// Hot mutable O(1) delta tier (protected by mu).
	delta sotaDelta

	// Cold immutable VPK1 leaves sorted strictly ascending by [minPK, maxPK].
	leaves []sotaVPK1Leaf

	// Reusable scratch buffers (protected by mu).
	encKey    [8]byte
	encVal    []byte
	vpkEncSc  storeio.VPK1EncodeScratch
	vpkOutBuf []byte
	readRow   SOTARow
	coldCount uint64
}

// OpenSOTAEngine opens or recovers a SOTAEngine inside opts.Dir.
// Crash recovery loads MANIFEST.sota, validates every referenced VPK1 leaf
// (CRC32C, schema hash, bounds, PK order), scans wal.vjw2 with fail-closed
// mid-log corruption detection, truncates any valid torn tail, and replays
// post-checkpoint records.
func OpenSOTAEngine(opts SOTAEngineOptions) (*SOTAEngine, error) {
	if err := validateSOTASchema(opts.Schema); err != nil {
		return nil, err
	}
	if opts.Dir == "" {
		return nil, errors.New("durable: sota engine requires non-empty Dir")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	walBufBytes := opts.WALBufBytes
	if walBufBytes <= 0 {
		walBufBytes = DefaultSOTAWALBufBytes
	}
	maxLeaf := opts.MaxLeafRows
	if maxLeaf <= 0 {
		maxLeaf = DefaultSOTAMaxLeafRows
	}
	keepHot := true
	if opts.disableDefaultKeepHot {
		keepHot = opts.KeepHotAfterCheckpoint
	}

	schemaCols := make([]storeio.VPK1ColSchema, len(opts.Schema.Cols))
	copy(schemaCols, opts.Schema.Cols)
	schema := storeio.VPK1Schema{Cols: schemaCols}
	schemaHash := schema.Hash()

	hot, err := store.NewInMemColumnarTable(toInMemSchema(schema))
	if err != nil {
		return nil, err
	}

	e := &SOTAEngine{
		dir:         opts.Dir,
		schema:      schema,
		schemaHash:  schemaHash,
		syncMode:    opts.SyncMode,
		maxLeaf:     maxLeaf,
		keepHot:     keepHot,
		hot:         hot,
		delta:       newSotaDelta(schema),
		walBuf:      make([]byte, walBufBytes),
		encVal:      make([]byte, 0, 256),
		nextLeafSeq: 1,
	}

	// 1. Load & validate MANIFEST.sota if present.
	manifestPath := filepath.Join(opts.Dir, sotaManifestName)
	var validLeafSeqs map[uint64]bool
	if rawM, err := os.ReadFile(manifestPath); err == nil {
		m, derr := decodeSOTAManifest(rawM, schemaHash)
		if derr != nil {
			return nil, derr
		}
		e.checkpointLSN = m.checkpointLSN
		e.nextLeafSeq = max(m.nextLeafSeq, 1)
		validLeafSeqs = make(map[uint64]bool, len(m.leaves))
		e.leaves = make([]sotaVPK1Leaf, 0, len(m.leaves))
		for _, lm := range m.leaves {
			lp := e.leafPath(lm.seq)
			lraw, lerr := os.ReadFile(lp)
			if lerr != nil {
				return nil, fmt.Errorf("durable: missing checkpointed VPK1 leaf %s: %w", lp, lerr)
			}
			if uint32(len(lraw)) != lm.fileSize || storeio.PageChecksum(lraw) != lm.fileCRC {
				return nil, storeio.ErrVPK1Corrupt
			}
			var view storeio.VPK1View
			if verr := storeio.OpenVPK1Into(lraw, schemaHash, &view); verr != nil {
				return nil, verr
			}
			if uint32(view.Rows()) != lm.rows {
				return nil, storeio.ErrVPK1Corrupt
			}
			e.leaves = append(e.leaves, sotaVPK1Leaf{meta: lm, raw: lraw, view: view})
			e.coldCount += uint64(lm.rows)
			validLeafSeqs[lm.seq] = true
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// 2. Scan & recover wal.vjw2 (fail-closed on mid-log corruption, truncate torn tail).
	walPath := filepath.Join(opts.Dir, sotaWALName)
	maxLSN := e.checkpointLSN
	var walValidEnd int64
	if rawWAL, err := os.ReadFile(walPath); err == nil {
		var tmpRow SOTARow
		validEnd, _, serr := storeio.ScanVJW2Stream(rawWAL, func(rec storeio.VJW2Record) error {
			if rec.LSN > maxLSN {
				maxLSN = rec.LSN
			}
			if rec.LSN <= e.checkpointLSN {
				return nil
			}
			return e.replayRecordLocked(rec, &tmpRow)
		})
		if serr != nil {
			return nil, serr
		}
		walValidEnd = int64(validEnd)
		if validEnd < len(rawWAL) {
			f, oerr := os.OpenFile(walPath, os.O_RDWR, 0o644)
			if oerr != nil {
				return nil, oerr
			}
			if terr := f.Truncate(walValidEnd); terr != nil {
				_ = f.Close()
				return nil, terr
			}
			if serr := f.Sync(); serr != nil {
				_ = f.Close()
				return nil, serr
			}
			if cerr := f.Close(); cerr != nil {
				return nil, cerr
			}
			if derr := syncDir(opts.Dir); derr != nil {
				return nil, derr
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	e.nextLSN.Store(maxLSN)
	e.maxAppliedLSN = maxLSN
	e.walBytes = walValidEnd

	// 3. Best-effort cleanup of orphan *.tmp or unreferenced leaf-*.vpk1 files.
	e.cleanupOrphans(validLeafSeqs)

	// 4. Open wal.vjw2 for append.
	wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := wf.Seek(walValidEnd, 0); err != nil {
		_ = wf.Close()
		return nil, err
	}
	e.walFile = wf
	if err := e.startWAL(opts); err != nil {
		_ = wf.Close()
		return nil, err
	}

	// 5. Publish wait-free hot InMemColumnarTable snapshot if cold/delta rows exist.
	if e.keepHot && (e.coldCount > 0 || e.delta.rows > 0) {
		if err := e.publishHotSnapshotLocked(); err != nil {
			_ = e.Close()
			return nil, err
		}
	}
	return e, nil
}

func (e *SOTAEngine) startWAL(opts SOTAEngineOptions) error {
	if e.syncMode == SOTASyncBuffered {
		return nil
	}
	ringBytes := opts.WALRingBytes
	if ringBytes <= 0 {
		ringBytes = storeio.DefaultVJW2RingBytes
	}
	maxSlots := opts.WALMaxSlots
	if maxSlots <= 0 {
		maxSlots = storeio.DefaultVJW2MaxSlots
	}
	gw, err := storeio.NewVJW2GroupWAL(e.walFile, storeio.VJW2Options{
		RingBytes: ringBytes,
		MaxSlots:  maxSlots,
		PowerSafe: e.syncMode == SOTASyncPowerSafe,
		OwnsFile:  false,
	})
	if err != nil {
		return err
	}
	e.groupWAL = gw
	return nil
}

func (e *SOTAEngine) leafPath(seq uint64) string {
	return filepath.Join(e.dir, fmt.Sprintf("%s%016x%s", sotaLeafPrefix, seq, sotaLeafSuffix))
}

func (e *SOTAEngine) cleanupOrphans(validSeqs map[uint64]bool) {
	entries, err := os.ReadDir(e.dir)
	if err != nil {
		return
	}
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(e.dir, name))
			continue
		}
		if strings.HasPrefix(name, sotaLeafPrefix) && strings.HasSuffix(name, sotaLeafSuffix) {
			hexStr := strings.TrimSuffix(strings.TrimPrefix(name, sotaLeafPrefix), sotaLeafSuffix)
			var seq uint64
			if _, err := fmt.Sscanf(hexStr, "%016x", &seq); err == nil {
				if validSeqs == nil || !validSeqs[seq] {
					_ = os.Remove(filepath.Join(e.dir, name))
				}
			}
		}
	}
}

func (e *SOTAEngine) replayRecordLocked(rec storeio.VJW2Record, tmpRow *SOTARow) error {
	switch rec.Op {
	case storeio.VJW2OpPut:
		if err := decodeSOTARowPayloadInto(tmpRow, e.schema, rec.Key, rec.Val); err != nil {
			return err
		}
		e.applyPutLocked(tmpRow.Ints[0], tmpRow, rec.LSN)
		return nil
	case storeio.VJW2OpDelete:
		if len(rec.Key) != 8 {
			return storeio.ErrVJW2Corrupt
		}
		pk := int64(binary.LittleEndian.Uint64(rec.Key))
		e.applyDeleteLocked(pk, rec.LSN)
		return nil
	case storeio.VJW2OpBatch:
		// Format: count(u32 LE) | repeated [op(u8) | keyLen(u32) | valLen(u32) | key | val].
		if len(rec.Val) < 4 {
			return storeio.ErrVJW2Corrupt
		}
		cnt := int(binary.LittleEndian.Uint32(rec.Val[0:4]))
		pos := 4
		for range cnt {
			if pos+9 > len(rec.Val) {
				return storeio.ErrVJW2Corrupt
			}
			op := storeio.VJW2Op(rec.Val[pos])
			kLen := int(binary.LittleEndian.Uint32(rec.Val[pos+1 : pos+5]))
			vLen := int(binary.LittleEndian.Uint32(rec.Val[pos+5 : pos+9]))
			pos += 9
			if pos+kLen+vLen > len(rec.Val) {
				return storeio.ErrVJW2Corrupt
			}
			sub := storeio.VJW2Record{
				Op:  op,
				LSN: rec.LSN,
				Key: rec.Val[pos : pos+kLen],
				Val: rec.Val[pos+kLen : pos+kLen+vLen],
			}
			pos += kLen + vLen
			if err := e.replayRecordLocked(sub, tmpRow); err != nil {
				return err
			}
		}
		if pos != len(rec.Val) {
			return storeio.ErrVJW2Corrupt
		}
		return nil
	default:
		return storeio.ErrVJW2Corrupt
	}
}

func (e *SOTAEngine) applyPutLocked(pk int64, row *SOTARow, lsn uint64) {
	if lsn > e.maxAppliedLSN {
		e.maxAppliedLSN = lsn
	}
	existingSlot, existingLSN, tag := e.delta.pkIndex.getAny(pk)
	if tag != 0 && lsn < existingLSN {
		return
	}
	if tag == 1 {
		e.delta.overwriteRow(existingSlot, row)
		_, _ = e.delta.pkIndex.put(pk, existingSlot, lsn)
		e.deltaDirty.Store(true)
		return
	}
	slot := e.delta.appendRow(row)
	if tag == 2 {
		// Replacing a tombstone in delta.
		e.delta.tombCount--
	} else if e.existsInHotOrColdLocked(pk) {
		e.delta.hasOverrides = true
	}
	_, _ = e.delta.pkIndex.put(pk, slot, lsn)
	e.deltaDirty.Store(true)
}

func (e *SOTAEngine) applyDeleteLocked(pk int64, lsn uint64) {
	if lsn > e.maxAppliedLSN {
		e.maxAppliedLSN = lsn
	}
	existingSlot, existingLSN, tag := e.delta.pkIndex.getAny(pk)
	if tag != 0 && lsn < existingLSN {
		return
	}
	applied, wasLive := e.delta.pkIndex.delete(pk, lsn)
	if !applied {
		return
	}
	if wasLive {
		e.delta.live[existingSlot] = false
	}
	if tag != 2 && (wasLive || e.existsInHotOrColdLocked(pk)) {
		e.delta.tombCount++
		e.delta.hasOverrides = true
	}
	e.deltaDirty.Store(true)
}

func (e *SOTAEngine) existsInHotOrColdLocked(pk int64) bool {
	if e.coldCount == 0 && !e.hasHotRows.Load() {
		return false
	}
	if hf := e.hotFast.Load(); hf != nil {
		if _, ok := hf.lookup(pk); ok {
			return true
		}
	} else if snap := e.hot.Snapshot(); snap != nil {
		if _, ok := snap.LookupInt64PK(pk); ok {
			return true
		}
	}
	if _, _, ok := e.findInColdLocked(pk); ok {
		return true
	}
	return false
}

func (e *SOTAEngine) findInColdLocked(pk int64) (leafIdx, rowIdx int, ok bool) {
	n := len(e.leaves)
	if n == 0 {
		return -1, -1, false
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if e.leaves[mid].meta.maxPK < pk {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n || pk < e.leaves[lo].meta.minPK {
		return -1, -1, false
	}
	r, found := e.leaves[lo].view.LookupInt64PK(pk)
	if !found {
		return -1, -1, false
	}
	return lo, r, true
}

// --- Write Path (Zero-JSON) --------------------------------------------------

// Put writes (inserts or updates) a typed row through the VJW2 WAL into the hot
// columnar tier with zero JSON encoding. In SOTASyncStrict / SOTASyncPowerSafe
// mode, concurrent callers execute VJW2GroupWAL.Append lock-free outside e.mu
// so 64+ writers coalesce into one fsync/F_FULLFSYNC group commit.
func (e *SOTAEngine) Put(row *SOTARow) (uint64, error) {
	if row == nil || !row.Valid[0] {
		return 0, errors.New("durable: sota row requires non-null int64 primary key in col 0")
	}
	pk := row.Ints[0]
	if e.syncMode == SOTASyncBuffered {
		return e.putBuffered(pk, row)
	}
	// Strict/PowerSafe group commit: encode & fsync completely OUTSIDE e.mu.
	var keyBuf [8]byte
	binary.LittleEndian.PutUint64(keyBuf[:], uint64(pk))
	var valStack [256]byte
	valBuf := encodeSOTARowPayloadInto(valStack[:0], e.schema, row)
	lsn := e.nextLSN.Add(1)
	if err := e.groupWAL.AppendWithLSN(storeio.VJW2OpPut, lsn, keyBuf[:], valBuf); err != nil {
		return 0, err
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return 0, ErrSOTAClosed
	}
	e.applyPutLocked(pk, row, lsn)
	e.mu.Unlock()
	return lsn, nil
}

func (e *SOTAEngine) putBuffered(pk int64, row *SOTARow) (uint64, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return 0, ErrSOTAClosed
	}
	lsn := e.nextLSN.Add(1)
	binary.LittleEndian.PutUint64(e.encKey[:], uint64(pk))
	e.encVal = encodeSOTARowPayloadInto(e.encVal[:0], e.schema, row)
	need, err := storeio.VJW2EncodedSize(8, len(e.encVal))
	if err != nil {
		e.mu.Unlock()
		return 0, err
	}
	if e.walBufPos+need > len(e.walBuf) {
		if err := e.flushWALBufLocked(); err != nil {
			e.mu.Unlock()
			return 0, err
		}
		if need > len(e.walBuf) {
			e.walBuf = make([]byte, need*2)
		}
	}
	out, err := storeio.EncodeVJW2Into(e.walBuf[:e.walBufPos], storeio.VJW2OpPut, lsn, e.encKey[:], e.encVal)
	if err != nil {
		e.mu.Unlock()
		return 0, err
	}
	e.walBufPos = len(out)
	e.applyPutLocked(pk, row, lsn)
	e.mu.Unlock()
	return lsn, nil
}

// Delete removes pk via a binary VJW2OpDelete frame and marks a hot tombstone.
func (e *SOTAEngine) Delete(pk int64) (uint64, error) {
	if e.syncMode == SOTASyncBuffered {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return 0, ErrSOTAClosed
		}
		lsn := e.nextLSN.Add(1)
		binary.LittleEndian.PutUint64(e.encKey[:], uint64(pk))
		need, err := storeio.VJW2EncodedSize(8, 0)
		if err != nil {
			e.mu.Unlock()
			return 0, err
		}
		if e.walBufPos+need > len(e.walBuf) {
			if err := e.flushWALBufLocked(); err != nil {
				e.mu.Unlock()
				return 0, err
			}
		}
		out, err := storeio.EncodeVJW2Into(e.walBuf[:e.walBufPos], storeio.VJW2OpDelete, lsn, e.encKey[:], nil)
		if err != nil {
			e.mu.Unlock()
			return 0, err
		}
		e.walBufPos = len(out)
		e.applyDeleteLocked(pk, lsn)
		e.mu.Unlock()
		return lsn, nil
	}
	var keyBuf [8]byte
	binary.LittleEndian.PutUint64(keyBuf[:], uint64(pk))
	lsn := e.nextLSN.Add(1)
	if err := e.groupWAL.AppendWithLSN(storeio.VJW2OpDelete, lsn, keyBuf[:], nil); err != nil {
		return 0, err
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return 0, ErrSOTAClosed
	}
	e.applyDeleteLocked(pk, lsn)
	e.mu.Unlock()
	return lsn, nil
}

func (e *SOTAEngine) flushWALBufLocked() error {
	if e.walBufPos == 0 || e.walFile == nil {
		return nil
	}
	b := e.walBuf[:e.walBufPos]
	for len(b) > 0 {
		n, err := e.walFile.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	e.walBytes += int64(e.walBufPos)
	e.walBufPos = 0
	return nil
}

// Flush drains buffered WAL bytes to the OS file (and syncs in buffered mode).
func (e *SOTAEngine) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrSOTAClosed
	}
	if e.syncMode != SOTASyncBuffered {
		return nil
	}
	if err := e.flushWALBufLocked(); err != nil {
		return err
	}
	return e.walFile.Sync()
}

// PublishHot compacts the mutable delta tier + cold leaves into a fresh
// wait-free InMemColumnarTable snapshot so point reads hit < 15 ns and scans
// hit >1.5B rows/s/core with 0 B/0 allocs (without rewriting VPK1 files).
func (e *SOTAEngine) PublishHot() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrSOTAClosed
	}
	return e.publishHotSnapshotLocked()
}

// --- Read Path (Zero-JSON, 0 B/0 allocs warm) --------------------------------

// GetInt64 returns the int64 value of col for pk (wait-free fast path when hot
// snapshot has no uncompacted delta overrides, 0 B/0 allocs warm).
func (e *SOTAEngine) GetInt64(pk int64, col int) (int64, bool) {
	if col < 0 || col >= len(e.schema.Cols) || e.schema.Cols[col].Kind != storeio.VPK1Int64 {
		return 0, false
	}
	// Wait-free <15 ns fast path when all rows reside in the published hot snapshot.
	if !e.deltaDirty.Load() {
		if hf := e.hotFast.Load(); hf != nil {
			rowID, ok := hf.lookup(pk)
			if !ok {
				return 0, false
			}
			return hf.getInt64(col, rowID)
		}
		if snap := e.hot.Snapshot(); snap != nil {
			rowID, ok := snap.LookupInt64PK(pk)
			if !ok {
				return 0, false
			}
			return snap.GetInt64(col, rowID)
		}
	}
	e.mu.RLock()
	if slot, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
		if tag == 2 {
			e.mu.RUnlock()
			return 0, false
		}
		cs := e.delta.colSlot[col]
		v := e.delta.intV[cs][slot]
		val := e.delta.ints[cs][slot]
		e.mu.RUnlock()
		return val, v
	}
	if snap := e.hot.Snapshot(); snap != nil {
		if rowID, ok := snap.LookupInt64PK(pk); ok {
			val, vok := snap.GetInt64(col, rowID)
			e.mu.RUnlock()
			return val, vok
		}
	}
	li, ri, ok := e.findInColdLocked(pk)
	if !ok {
		e.mu.RUnlock()
		return 0, false
	}
	val, vok := e.leaves[li].view.GetInt64(col, ri)
	e.mu.RUnlock()
	return val, vok
}

// GetRowInto populates dst with all typed columns for pk (0 B/0 allocs warm).
func (e *SOTAEngine) GetRowInto(pk int64, dst *SOTARow) bool {
	if dst == nil {
		return false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if slot, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
		if tag == 2 {
			return false
		}
		e.delta.readRowInto(slot, dst)
		return true
	}
	if snap := e.hot.Snapshot(); snap != nil {
		if rowID, ok := snap.LookupInt64PK(pk); ok {
			dst.StrBuf = dst.StrBuf[:0]
			for c, cs := range e.schema.Cols {
				switch cs.Kind {
				case storeio.VPK1Int64:
					v, vok := snap.GetInt64(c, rowID)
					dst.Ints[c] = v
					dst.Valid[c] = vok
				case storeio.VPK1String:
					b, vok := snap.GetDictBytes(c, rowID)
					dst.Valid[c] = vok
					if vok {
						off := uint32(len(dst.StrBuf))
						dst.StrBuf = append(dst.StrBuf, b...)
						dst.StrOff[c] = off
						dst.StrLen[c] = uint32(len(b))
					}
				default:
					// Fall back to cold VPK1 leaf for float64/bool (InMemSnapshot omits public float/bool getter).
					if li, ri, cok := e.findInColdLocked(pk); cok {
						e.readColdColInto(li, ri, c, cs.Kind, dst)
					} else {
						dst.Valid[c] = false
					}
				}
			}
			return true
		}
	}
	li, ri, ok := e.findInColdLocked(pk)
	if !ok {
		return false
	}
	dst.StrBuf = dst.StrBuf[:0]
	for c, cs := range e.schema.Cols {
		e.readColdColInto(li, ri, c, cs.Kind, dst)
	}
	return true
}

func (e *SOTAEngine) readColdColInto(leafIdx, rowIdx, col int, kind storeio.VPK1ColKind, dst *SOTARow) {
	v := &e.leaves[leafIdx].view
	switch kind {
	case storeio.VPK1Int64:
		val, ok := v.GetInt64(col, rowIdx)
		dst.Ints[col] = val
		dst.Valid[col] = ok
	case storeio.VPK1Float64:
		val, ok := v.GetFloat64(col, rowIdx)
		dst.Floats[col] = val
		dst.Valid[col] = ok
	case storeio.VPK1Bool:
		val, ok := v.GetBool(col, rowIdx)
		dst.Bools[col] = val
		dst.Valid[col] = ok
	case storeio.VPK1String:
		off := uint32(len(dst.StrBuf))
		var ok bool
		dst.StrBuf, ok = v.GetStringInto(col, rowIdx, dst.StrBuf)
		dst.Valid[col] = ok
		if ok {
			dst.StrOff[col] = off
			dst.StrLen[col] = uint32(len(dst.StrBuf)) - off
		}
	}
}

// FilterSumInt64 executes COUNT and SUM(sumCol) where filterCol is in [lo, hi]
// directly over columnar stripes (>1.5B rows/s/core, 0 B/0 allocs warm).
func (e *SOTAEngine) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count, sum int64) {
	if lo > hi || filterCol < 0 || sumCol < 0 || filterCol >= len(e.schema.Cols) || sumCol >= len(e.schema.Cols) {
		return 0, 0
	}
	// Wait-free ultra-fast path over published hot snapshot (>1.5B-5B rows/s/core).
	if !e.deltaDirty.Load() {
		if hf := e.hotFast.Load(); hf != nil {
			return hf.filterSumInt64(filterCol, lo, hi, sumCol)
		}
		if snap := e.hot.Snapshot(); snap != nil {
			return snap.FilterSumInt64(filterCol, lo, hi, sumCol)
		}
	}
	e.mu.RLock()
	defer e.mu.RUnlock()

	fSlot := e.delta.colSlot[filterCol]
	sSlot := e.delta.colSlot[sumCol]

	// 1. Scan delta live rows.
	if e.delta.rows > 0 {
		fv := e.delta.ints[fSlot]
		fOK := e.delta.intV[fSlot]
		sv := e.delta.ints[sSlot]
		sOK := e.delta.intV[sSlot]
		live := e.delta.live
		for r := range e.delta.rows {
			if !live[r] || !fOK[r] || !sOK[r] {
				continue
			}
			v := fv[r]
			if v >= lo && v <= hi {
				count++
				sum += sv[r]
			}
		}
	}

	// 2. Scan hot snapshot (if it reflects cold only), otherwise cold VPK1 leaves.
	// This prevents double-counting delta rows after PublishHot() + subsequent writes.
	if snap := e.hot.Snapshot(); snap != nil && !e.hotMergedDelta {
		if !e.delta.hasOverrides {
			hc, hs := snap.FilterSumInt64(filterCol, lo, hi, sumCol)
			return count + hc, sum + hs
		}
		// Exact fallback when uncompacted delta overrides/tombstones overlap hot.
		st := snap.Stats()
		for rowID := uint32(0); uint64(rowID) < st.Rows; rowID++ {
			pk, ok := snap.GetInt64(0, rowID)
			if !ok {
				continue
			}
			if _, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
				continue // overridden or deleted in delta
			}
			fv, fok := snap.GetInt64(filterCol, rowID)
			if !fok || fv < lo || fv > hi {
				continue
			}
			sv, sok := snap.GetInt64(sumCol, rowID)
			if sok {
				count++
				sum += sv
			}
		}
		return count, sum
	}

	for li := range e.leaves {
		lv := &e.leaves[li].view
		if !e.delta.hasOverrides {
			lc, ls := lv.FilterSumInt64(filterCol, lo, hi, sumCol)
			count += lc
			sum += ls
			continue
		}
		for r := range lv.Rows() {
			pk, ok := lv.GetInt64(0, r)
			if !ok {
				continue
			}
			if _, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
				continue
			}
			fv, fok := lv.GetInt64(filterCol, r)
			if !fok || fv < lo || fv > hi {
				continue
			}
			sv, sok := lv.GetInt64(sumCol, r)
			if sok {
				count++
				sum += sv
			}
		}
	}
	return count, sum
}

// --- Checkpoint / Compaction to Immutable VPK1 Leaves ------------------------

// Checkpoint durably merges all live rows (cold VPK1 leaves + hot + delta) into
// new CRC32C-authenticated immutable VPK1 binary leaf files, atomically updates
// MANIFEST.sota with fsync + dirSync, truncates wal.vjw2, removes obsolete
// leaves, and optionally refreshes the wait-free InMemColumnarTable snapshot.
func (e *SOTAEngine) Checkpoint() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrSOTAClosed
	}

	// Ensure buffered WAL frames are written before recording checkpointLSN.
	if e.syncMode == SOTASyncBuffered {
		if err := e.flushWALBufLocked(); err != nil {
			return err
		}
		if err := e.walFile.Sync(); err != nil {
			return err
		}
	}

	// Collect all live PKs sorted ascending, keeping the latest version from delta > cold.
	ckptLSN := e.maxAppliedLSN
	rows := e.collectAllLiveRowsLocked()

	oldLeaves := e.leaves
	var newLeaves []sotaVPK1Leaf
	var newMeta []sotaManifestLeaf
	var totalCold uint64

	if len(rows) > 0 {
		colCount := len(e.schema.Cols)
		cols := make([]storeio.VPK1ColumnInput, colCount)
		for start := 0; start < len(rows); start += e.maxLeaf {
			end := min(start+e.maxLeaf, len(rows))
			batch := rows[start:end]
			n := len(batch)
			for c, cs := range e.schema.Cols {
				valid := make([]bool, n)
				allValid := true
				switch cs.Kind {
				case storeio.VPK1Int64:
					vals := make([]int64, n)
					for i, r := range batch {
						vals[i] = r.Ints[c]
						valid[i] = r.Valid[c]
						if !valid[i] {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Ints: vals, Valid: valid}
				case storeio.VPK1Float64:
					vals := make([]float64, n)
					for i, r := range batch {
						vals[i] = r.Floats[c]
						valid[i] = r.Valid[c]
						if !valid[i] {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Floats: vals, Valid: valid}
				case storeio.VPK1Bool:
					vals := make([]bool, n)
					for i, r := range batch {
						vals[i] = r.Bools[c]
						valid[i] = r.Valid[c]
						if !valid[i] {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Bools: vals, Valid: valid}
				case storeio.VPK1String:
					vals := make([][]byte, n)
					for i, r := range batch {
						valid[i] = r.Valid[c]
						if valid[i] {
							vals[i] = r.StringBytes(c)
						} else {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Strings: vals, Valid: valid}
				}
			}

			var err error
			e.vpkOutBuf, err = storeio.EncodeVPK1Into(e.vpkOutBuf[:0], e.schema, true, cols, &e.vpkEncSc)
			if err != nil {
				return err
			}
			leafCopy := make([]byte, len(e.vpkOutBuf))
			copy(leafCopy, e.vpkOutBuf)

			var view storeio.VPK1View
			if err := storeio.OpenVPK1Into(leafCopy, e.schemaHash, &view); err != nil {
				return err
			}

			seq := e.nextLeafSeq
			e.nextLeafSeq++
			lp := e.leafPath(seq)
			if err := writeFileAtomicSync(lp, leafCopy); err != nil {
				return err
			}
			meta := sotaManifestLeaf{
				seq:      seq,
				minPK:    batch[0].Ints[0],
				maxPK:    batch[n-1].Ints[0],
				rows:     uint32(n),
				fileSize: uint32(len(leafCopy)),
				fileCRC:  storeio.PageChecksum(leafCopy),
			}
			newMeta = append(newMeta, meta)
			newLeaves = append(newLeaves, sotaVPK1Leaf{meta: meta, raw: leafCopy, view: view})
			totalCold += uint64(n)
		}
	}

	// Atomically write & fsync MANIFEST.sota BEFORE truncating WAL or removing old leaves.
	m := sotaManifest{
		schemaHash:    e.schemaHash,
		checkpointLSN: ckptLSN,
		nextLeafSeq:   e.nextLeafSeq,
		leaves:        newMeta,
	}
	manifestBytes := encodeSOTAManifest(&m)
	if err := writeFileAtomicSync(filepath.Join(e.dir, sotaManifestName), manifestBytes); err != nil {
		return err
	}
	if err := syncDir(e.dir); err != nil {
		return err
	}

	// Safe to reset/truncate wal.vjw2 now that MANIFEST.sota is durable.
	if err := e.truncateWALLocked(); err != nil {
		return err
	}

	// Remove obsolete VPK1 leaf files.
	for _, old := range oldLeaves {
		_ = os.Remove(e.leafPath(old.meta.seq))
	}

	e.leaves = newLeaves
	e.coldCount = totalCold
	e.checkpointLSN = ckptLSN
	e.delta.reset()
	e.hotMergedDelta = false
	e.deltaDirty.Store(false)

	if e.keepHot {
		if err := e.publishHotSnapshotFromRowsLocked(rows, false); err != nil {
			return err
		}
	} else {
		// Clear hot snapshot if cold-only mode was requested.
		emptyHot, err := store.NewInMemColumnarTable(toInMemSchema(e.schema))
		if err == nil {
			e.hot = emptyHot
		}
		e.hotFast.Store(nil)
		e.hasHotRows.Store(false)
	}
	return nil
}

func (e *SOTAEngine) collectAllLiveRowsLocked() []SOTARow {
	byPK := make(map[int64]SOTARow, int(e.coldCount)+e.delta.rows)

	// 1. Seed from cold VPK1 leaves.
	for li := range e.leaves {
		lv := &e.leaves[li].view
		for r := range lv.Rows() {
			var row SOTARow
			for c, cs := range e.schema.Cols {
				e.readColdColInto(li, r, c, cs.Kind, &row)
			}
			byPK[row.Ints[0]] = row
		}
	}

	// 2. Apply delta live rows and tombstones (strictly newer than cold).
	for i := range e.delta.pkIndex.entries {
		ent := &e.delta.pkIndex.entries[i]
		if ent.tag == 0 {
			continue
		}
		if ent.tag == 2 {
			delete(byPK, ent.pk)
			continue
		}
		var row SOTARow
		e.delta.readRowInto(ent.slot, &row)
		byPK[ent.pk] = row
	}

	out := make([]SOTARow, 0, len(byPK))
	for _, r := range byPK {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b SOTARow) int {
		if a.Ints[0] < b.Ints[0] {
			return -1
		}
		if a.Ints[0] > b.Ints[0] {
			return 1
		}
		return 0
	})
	return out
}

func (e *SOTAEngine) publishHotSnapshotLocked() error {
	rows := e.collectAllLiveRowsLocked()
	return e.publishHotSnapshotFromRowsLocked(rows, e.delta.rows > 0 || e.delta.tombCount > 0)
}

func (e *SOTAEngine) publishHotSnapshotFromRowsLocked(rows []SOTARow, mergedDelta bool) error {
	tbl, err := store.NewInMemColumnarTable(toInMemSchema(e.schema))
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		b := tbl.NewBuilder()
		for i := range rows {
			r := &rows[i]
			for c, cs := range e.schema.Cols {
				if !r.Valid[c] {
					continue
				}
				switch cs.Kind {
				case storeio.VPK1Int64:
					b.SetInt64(c, r.Ints[c])
				case storeio.VPK1Float64:
					b.SetFloat64(c, r.Floats[c])
				case storeio.VPK1Bool:
					b.SetBool(c, r.Bools[c])
				case storeio.VPK1String:
					b.SetDictBytes(c, r.StringBytes(c))
				}
			}
			b.CommitRow()
		}
		if _, err := b.Publish(); err != nil {
			return err
		}
	}
	e.hot = tbl
	e.hotFast.Store(buildSotaHotFast(e.schema, rows))
	e.hasHotRows.Store(len(rows) > 0)
	e.hotMergedDelta = mergedDelta
	e.deltaDirty.Store(false)
	return nil
}

func (e *SOTAEngine) truncateWALLocked() error {
	if e.groupWAL != nil {
		if err := e.groupWAL.Close(); err != nil {
			return err
		}
		e.groupWAL = nil
	}
	if e.walFile != nil {
		if err := e.walFile.Truncate(0); err != nil {
			return err
		}
		if _, err := e.walFile.Seek(0, 0); err != nil {
			return err
		}
		if err := e.walFile.Sync(); err != nil {
			return err
		}
	}
	e.walBufPos = 0
	e.walBytes = 0
	if e.syncMode != SOTASyncBuffered {
		gw, err := storeio.NewVJW2GroupWAL(e.walFile, storeio.VJW2Options{
			RingBytes: storeio.DefaultVJW2RingBytes,
			MaxSlots:  storeio.DefaultVJW2MaxSlots,
			PowerSafe: e.syncMode == SOTASyncPowerSafe,
			OwnsFile:  false,
		})
		if err != nil {
			return err
		}
		e.groupWAL = gw
	}
	return syncDir(e.dir)
}

func writeFileAtomicSync(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	rem := data
	for len(rem) > 0 {
		n, werr := f.Write(rem)
		if werr != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return werr
		}
		rem = rem[n:]
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// Stats returns current disk, row, and WAL counters.
func (e *SOTAEngine) Stats() SOTAEngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var leafBytes int64
	for i := range e.leaves {
		leafBytes += int64(len(e.leaves[i].raw))
	}
	var mBytes int64
	if fi, err := os.Stat(filepath.Join(e.dir, sotaManifestName)); err == nil {
		mBytes = fi.Size()
	}
	var walBytes = e.walBytes + int64(e.walBufPos)
	var walSyncs uint64
	if e.groupWAL != nil {
		gs := e.groupWAL.Stats()
		walBytes = int64(gs.BytesWritten)
		walSyncs = gs.Syncs
	}
	var hotRows uint64
	if snap := e.hot.Snapshot(); snap != nil {
		hotRows = snap.Stats().LiveRows
	}
	return SOTAEngineStats{
		HotRows:       hotRows,
		DeltaRows:     uint64(e.delta.pkIndex.live),
		ColdRows:      e.coldCount,
		ColdLeaves:    len(e.leaves),
		LeafBytes:     leafBytes,
		WALBytes:      walBytes,
		ManifestBytes: mBytes,
		TotalDisk:     leafBytes + walBytes + mBytes,
		CheckpointLSN: e.checkpointLSN,
		NextLSN:       e.nextLSN.Load(),
		WALSyncs:      walSyncs,
	}
}

// Close flushes pending buffered WAL frames, stops VJW2GroupWAL if active, and
// closes the WAL file handle. Close is idempotent.
func (e *SOTAEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	var firstErr error
	if e.groupWAL != nil {
		if err := e.groupWAL.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		e.groupWAL = nil
	} else if e.walBufPos > 0 {
		if err := e.flushWALBufLocked(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if e.walFile != nil {
		if err := e.walFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		e.walFile = nil
	}
	return firstErr
}

// --- Wait-free L1/L2 Flat Columnar Hot Read & Scan Snapshot -----------------

type sotaHotIntCol struct {
	base     int64
	minVal   int64
	maxVal   int64
	bitWidth uint8 // 0, 8, 16, 32, 64
	allValid bool
	vals8    []uint8
	vals16   []uint16
	vals32   []uint32
	vals64   []int64
	valid    []uint64
}

func (c *sotaHotIntCol) get(row int) (int64, bool) {
	if !c.allValid && c.valid[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
		return 0, false
	}
	switch c.bitWidth {
	case 0:
		return c.base, true
	case 8:
		return c.base + int64(c.vals8[row]), true
	case 16:
		return c.base + int64(c.vals16[row]), true
	case 32:
		return c.base + int64(c.vals32[row]), true
	default:
		return c.vals64[row], true
	}
}

type sotaHotFast struct {
	rows   int
	dense  bool // true when PKs are strictly contiguous [minPK, minPK+rows-1]
	minPK  int64
	maxPK  int64
	pkIdx  sotaPKMap // used only when !dense
	intCol []sotaHotIntCol
	colMap []int
}

func buildSotaHotFast(schema storeio.VPK1Schema, rows []SOTARow) *sotaHotFast {
	n := len(rows)
	if n == 0 {
		return nil
	}
	colMap := make([]int, len(schema.Cols))
	nInts := 0
	for c, cs := range schema.Cols {
		if cs.Kind == storeio.VPK1Int64 {
			colMap[c] = nInts
			nInts++
		} else {
			colMap[c] = -1
		}
	}
	minPK, maxPK := rows[0].Ints[0], rows[n-1].Ints[0]
	dense := uint64(maxPK)-uint64(minPK)+1 == uint64(n)
	hf := &sotaHotFast{
		rows:   n,
		dense:  dense,
		minPK:  minPK,
		maxPK:  maxPK,
		intCol: make([]sotaHotIntCol, nInts),
		colMap: colMap,
	}
	if !dense {
		hf.pkIdx.init(n)
		for i := range n {
			hf.pkIdx.putNoLSNCheck(rows[i].Ints[0], uint32(i))
		}
	}
	for c, cs := range schema.Cols {
		if cs.Kind != storeio.VPK1Int64 {
			continue
		}
		slot := colMap[c]
		var minV, maxV int64
		nonNull := 0
		for i := range n {
			if !rows[i].Valid[c] {
				continue
			}
			v := rows[i].Ints[c]
			if nonNull == 0 {
				minV, maxV = v, v
			} else {
				if v < minV {
					minV = v
				}
				if v > maxV {
					maxV = v
				}
			}
			nonNull++
		}
		ic := sotaHotIntCol{
			base:     minV,
			minVal:   minV,
			maxVal:   maxV,
			allValid: nonNull == n,
		}
		if !ic.allValid {
			ic.valid = make([]uint64, (n+63)>>6)
			for i := range n {
				if rows[i].Valid[c] {
					ic.valid[i>>6] |= uint64(1) << uint(i&63)
				}
			}
		}
		if nonNull > 0 {
			span := uint64(maxV) - uint64(minV)
			switch {
			case span == 0:
				ic.bitWidth = 0
			case span <= 0xFF:
				ic.bitWidth = 8
				ic.vals8 = make([]uint8, n)
				for i := range n {
					ic.vals8[i] = uint8(uint64(rows[i].Ints[c]) - uint64(minV))
				}
			case span <= 0xFFFF:
				ic.bitWidth = 16
				ic.vals16 = make([]uint16, n)
				for i := range n {
					ic.vals16[i] = uint16(uint64(rows[i].Ints[c]) - uint64(minV))
				}
			case span <= 0xFFFFFFFF:
				ic.bitWidth = 32
				ic.vals32 = make([]uint32, n)
				for i := range n {
					ic.vals32[i] = uint32(uint64(rows[i].Ints[c]) - uint64(minV))
				}
			default:
				ic.bitWidth = 64
				ic.vals64 = make([]int64, n)
				for i := range n {
					ic.vals64[i] = rows[i].Ints[c]
				}
			}
		}
		hf.intCol[slot] = ic
	}
	return hf
}

func (hf *sotaHotFast) lookup(pk int64) (int, bool) {
	if pk < hf.minPK || pk > hf.maxPK {
		return 0, false
	}
	if hf.dense {
		return int(uint64(pk) - uint64(hf.minPK)), true
	}
	slot, _, ok := hf.pkIdx.get(pk)
	return int(slot), ok
}

func (hf *sotaHotFast) getInt64(col, row int) (int64, bool) {
	slot := hf.colMap[col]
	if slot < 0 {
		return 0, false
	}
	return hf.intCol[slot].get(row)
}

func (hf *sotaHotFast) filterSumInt64(filterCol int, lo, hi int64, sumCol int) (int64, int64) {
	fSlot := hf.colMap[filterCol]
	sSlot := hf.colMap[sumCol]
	if fSlot < 0 || sSlot < 0 || lo > hi {
		return 0, 0
	}
	fc := &hf.intCol[fSlot]
	sc := &hf.intCol[sSlot]
	n := hf.rows
	if n == 0 || fc.maxVal < lo || fc.minVal > hi {
		return 0, 0
	}
	if fc.allValid && sc.allValid {
		// 8-way unrolled branchless unsigned-range loops (>2-5B rows/s/core, 0 B/0).
		if fc.bitWidth == 8 && sc.bitWidth == 16 {
			loRel := lo - fc.base
			hiRel := hi - fc.base
			if loRel < 0 {
				loRel = 0
			}
			if loRel > 255 || hiRel < 0 {
				return 0, 0
			}
			if hiRel > 255 {
				hiRel = 255
			}
			loU := uint8(loRel)
			spanU := uint8(hiRel - loRel)
			fv := fc.vals8[:n]
			sv := sc.vals16[:n]
			_ = fv[n-1]
			_ = sv[n-1]
			var c0, c1, c2, c3 int64
			var s0, s1, s2, s3 int64
			i := 0
			for ; i+7 < n; i += 8 {
				var m0, m1, m2, m3, m4, m5, m6, m7 int64
				if fv[i]-loU <= spanU {
					m0 = 1
				}
				if fv[i+1]-loU <= spanU {
					m1 = 1
				}
				if fv[i+2]-loU <= spanU {
					m2 = 1
				}
				if fv[i+3]-loU <= spanU {
					m3 = 1
				}
				if fv[i+4]-loU <= spanU {
					m4 = 1
				}
				if fv[i+5]-loU <= spanU {
					m5 = 1
				}
				if fv[i+6]-loU <= spanU {
					m6 = 1
				}
				if fv[i+7]-loU <= spanU {
					m7 = 1
				}
				c0 += m0 + m4
				c1 += m1 + m5
				c2 += m2 + m6
				c3 += m3 + m7
				s0 += (int64(sv[i]) & -m0) + (int64(sv[i+4]) & -m4)
				s1 += (int64(sv[i+1]) & -m1) + (int64(sv[i+5]) & -m5)
				s2 += (int64(sv[i+2]) & -m2) + (int64(sv[i+6]) & -m6)
				s3 += (int64(sv[i+3]) & -m3) + (int64(sv[i+7]) & -m7)
			}
			c := c0 + c1 + c2 + c3
			dsum := s0 + s1 + s2 + s3
			for ; i < n; i++ {
				if fv[i]-loU <= spanU {
					c++
					dsum += int64(sv[i])
				}
			}
			return c, dsum + c*sc.base
		}
		if fc.bitWidth == 8 && sc.bitWidth == 32 {
			loRel := max(int64(0), lo-fc.base)
			hiRel := min(int64(255), hi-fc.base)
			if loRel > hiRel {
				return 0, 0
			}
			loU, spanU := uint8(loRel), uint8(hiRel-loRel)
			fv, sv := fc.vals8[:n], sc.vals32[:n]
			_ = fv[n-1]
			_ = sv[n-1]
			var c, dsum int64
			for i := range n {
				var m int64
				if fv[i]-loU <= spanU {
					m = 1
				}
				c += m
				dsum += int64(sv[i]) & -m
			}
			return c, dsum + c*sc.base
		}
		if fc.bitWidth == 16 && sc.bitWidth == 16 {
			loRel := max(int64(0), lo-fc.base)
			hiRel := min(int64(65535), hi-fc.base)
			if loRel > hiRel {
				return 0, 0
			}
			loU, spanU := uint16(loRel), uint16(hiRel-loRel)
			fv, sv := fc.vals16[:n], sc.vals16[:n]
			_ = fv[n-1]
			_ = sv[n-1]
			var c, dsum int64
			for i := range n {
				var m int64
				if fv[i]-loU <= spanU {
					m = 1
				}
				c += m
				dsum += int64(sv[i]) & -m
			}
			return c, dsum + c*sc.base
		}
	}
	var count, sum int64
	for i := range n {
		fv, ok := fc.get(i)
		if !ok || fv < lo || fv > hi {
			continue
		}
		sv, ok2 := sc.get(i)
		if ok2 {
			count++
			sum += sv
		}
	}
	return count, sum
}
