package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"slices"
	"sync"
)

const (
	dml1Magic0    = 'D'
	dml1Magic1    = 'M'
	dml1Magic2    = 'L'
	dml1Magic3    = '1'
	dml1Version   = 1
	dml1HdrLen    = 32
	dml1CRCOffset = 28
	dml1RecSize   = 24 // txID(8) + val(8) + rowID(4) + colID(2) + op(1) + flags(1)
	dml1HashMul   = uint32(0x9e3779b1)
)

// DML1Op identifies the operation stored in one DML1 differential MVCC entry.
type DML1Op uint8

const (
	DML1OpSetInt64 DML1Op = iota + 1
	DML1OpSetFloat64
	DML1OpSetBool
	DML1OpSetBytes
	DML1OpSetNull
	DML1OpDelete
	DML1OpRestore
)

func (op DML1Op) valid() bool {
	return op >= DML1OpSetInt64 && op <= DML1OpRestore
}

var (
	// ErrDML1Corrupt reports a truncated, overflowed, out-of-bounds, or CRC-failed DML1 buffer.
	ErrDML1Corrupt = errors.New("storeio: corrupt DML1 differential patch log")
	// ErrDML1SchemaMismatch reports a baseSchemaHash mismatch against the target VPK1 leaf.
	ErrDML1SchemaMismatch = errors.New("storeio: DML1 schema hash mismatch")
	// ErrDML1InvalidRow reports a rowID outside [0, baseRows) or invalid colID.
	ErrDML1InvalidRow = errors.New("storeio: DML1 invalid row or column index")
	// ErrDML1NonMonotonicTx reports an append with txID < last appended txID.
	ErrDML1NonMonotonicTx = errors.New("storeio: DML1 txID must be non-decreasing")
	// ErrDML1PoolExhausted reports that a fixed-size DML1SlabPool has no free slots.
	ErrDML1PoolExhausted = errors.New("storeio: DML1 slab pool exhausted")
)

var dml1CRCTable = crc32c.Table

func dml1CRC32(hdrPrefix, payload []byte) uint32 {
	c := crc32.Update(0, dml1CRCTable, hdrPrefix)
	return crc32.Update(c, dml1CRCTable, payload)
}

// DML1Entry is one fixed 32-byte pointer-free MVCC differential patch entry.
type DML1Entry struct {
	txID  uint64
	val   uint64 // int64 bits, float64 bits, bool (0/1), or strOff | (strLen << 32)
	rowID uint32
	prev  int32 // previous entry index for same rowID, or -1
	colID uint16
	op    DML1Op
	flags uint8
}

type dml1RowSlot struct {
	rowID uint32
	head  int32
	gen   uint32
}

// DML1PatchLog is a pointer-free (noscan) per-leaf MVCC differential patch log
// attached to an immutable VPK1/VPK2 columnar leaf.
//
// Reads of unpatched rows pay a single nil/bit test (< 1 ns). Updates and deletes
// append one flat 32-byte entry in O(1) without rewriting compressed columns.
// Range aggregations run base.FilterSumInt64 plus an O(K) delta compensation
// over strictly the K patched rows. Zero unsafe is used.
type DML1PatchLog struct {
	baseRows       uint32
	colCount       uint16
	baseSchemaHash uint64
	lastTxID       uint64
	hasDelete      bool
	gen            uint32
	poolSlot       int32 // -1 when standalone, >= 0 when owned by DML1SlabPool

	entries     []DML1Entry
	strArena    []byte
	rowHasPatch []uint64 // 1 bit per rowID; fast skip for unpatched rows
	tombstones  []uint64 // 1 bit per rowID at latest committed txID
	patchedRows []uint32 // unique rowIDs with at least one patch entry (len == K)
	rowMap      []dml1RowSlot
	rowMask     uint32
	rowCount    int
}

func dml1NextMapCap(entryCap int) int {
	need := entryCap * 2
	if need < 64 {
		return 64
	}
	c := 64
	for c < need {
		c <<= 1
	}
	return c
}

// NewDML1PatchLog allocates a pointer-free differential patch log bound to an
// immutable leaf of baseRows rows, colCount columns, and baseSchemaHash.
func NewDML1PatchLog(baseRows uint32, colCount uint16, baseSchemaHash uint64) (*DML1PatchLog, error) {
	if colCount == 0 || int(colCount) > vpk1MaxCols || int(baseRows) > vpk1MaxRows {
		return nil, ErrDML1InvalidRow
	}
	words := (uint64(baseRows) + 63) / 64
	const initMapCap = 64
	return &DML1PatchLog{
		baseRows:       baseRows,
		colCount:       colCount,
		baseSchemaHash: baseSchemaHash,
		gen:            1,
		poolSlot:       -1,
		entries:        make([]DML1Entry, 0, 64),
		rowHasPatch:    make([]uint64, words),
		tombstones:     make([]uint64, words),
		patchedRows:    make([]uint32, 0, 64),
		rowMap:         make([]dml1RowSlot, initMapCap),
		rowMask:        initMapCap - 1,
	}, nil
}

// Reserve pre-allocates patch capacity (entries, string arena, patchedRows, and
// rowMap) so warm OLTP updates perform 0 B/op, 0 allocs/op.
func (p *DML1PatchLog) Reserve(entryCap, strCap int) {
	if p == nil {
		return
	}
	if entryCap > cap(p.entries) {
		next := make([]DML1Entry, len(p.entries), entryCap)
		copy(next, p.entries)
		p.entries = next
	}
	if entryCap > cap(p.patchedRows) {
		next := make([]uint32, len(p.patchedRows), entryCap)
		copy(next, p.patchedRows)
		p.patchedRows = next
	}
	wantMapCap := dml1NextMapCap(entryCap)
	if wantMapCap > len(p.rowMap) {
		p.rehashRowMap(wantMapCap)
	}
	if strCap > cap(p.strArena) {
		next := make([]byte, len(p.strArena), strCap)
		copy(next, p.strArena)
		p.strArena = next
	}
}

// Reset clears all patch entries in O(K) while retaining allocated backing
// storage for zero-alloc reuse across compaction cycles.
func (p *DML1PatchLog) Reset() {
	if p == nil {
		return
	}
	p.lastTxID = 0
	p.hasDelete = false
	p.entries = p.entries[:0]
	p.strArena = p.strArena[:0]
	if len(p.patchedRows) <= len(p.rowHasPatch) {
		for _, r := range p.patchedRows {
			w := r >> 6
			p.rowHasPatch[w] = 0
			p.tombstones[w] = 0
		}
	} else {
		clear(p.rowHasPatch)
		clear(p.tombstones)
	}
	p.patchedRows = p.patchedRows[:0]
	p.gen++
	if p.gen == 0 {
		for i := range p.rowMap {
			p.rowMap[i].gen = 0
		}
		p.gen = 1
	}
	p.rowCount = 0
}

// DML1SlabPoolConfig configures a pre-sized pointer-free slab and ring pool
// for zero-steady-state-allocation DML1PatchLog lifecycle management.
type DML1SlabPoolConfig struct {
	MaxLogs  int
	BaseRows uint32
	EntryCap int
	StrCap   int
}

// DML1SlabPool manages a fixed ring of DML1PatchLog instances backed by
// contiguous pointer-free (noscan) slabs with zero steady-state heap growth.
type DML1SlabPool struct {
	mu              sync.Mutex
	cfg             DML1SlabPoolConfig
	wordsPerLog     int
	mapCap          int
	entriesSlab     []DML1Entry
	strSlab         []byte
	rowBitsSlab     []uint64
	tombstonesSlab  []uint64
	patchedRowsSlab []uint32
	rowMapSlab      []dml1RowSlot
	logs            []DML1PatchLog
	freeRing        []int
	head            int
	tail            int
	freeCount       int
}

// NewDML1SlabPool allocates contiguous pointer-free backing slabs for cfg.MaxLogs
// reusable patch logs upfront so Acquire/Release/Update/Reset allocate 0 B/op.
func NewDML1SlabPool(cfg DML1SlabPoolConfig) (*DML1SlabPool, error) {
	if cfg.MaxLogs <= 0 || int(cfg.BaseRows) > vpk1MaxRows || cfg.EntryCap < 0 || cfg.StrCap < 0 {
		return nil, ErrDML1InvalidRow
	}
	entryCap := cfg.EntryCap
	if entryCap < 64 {
		entryCap = 64
	}
	cfg.EntryCap = entryCap
	words := int((uint64(cfg.BaseRows) + 63) / 64)
	mapCap := dml1NextMapCap(entryCap)
	n := cfg.MaxLogs

	pool := &DML1SlabPool{
		cfg:             cfg,
		wordsPerLog:     words,
		mapCap:          mapCap,
		entriesSlab:     make([]DML1Entry, n*entryCap),
		rowBitsSlab:     make([]uint64, n*words),
		tombstonesSlab:  make([]uint64, n*words),
		patchedRowsSlab: make([]uint32, n*entryCap),
		rowMapSlab:      make([]dml1RowSlot, n*mapCap),
		logs:            make([]DML1PatchLog, n),
		freeRing:        make([]int, n),
		freeCount:       n,
	}
	if cfg.StrCap > 0 {
		pool.strSlab = make([]byte, n*cfg.StrCap)
	}
	for i := range n {
		pool.freeRing[i] = i
		pool.bindLog(i)
	}
	return pool, nil
}

func (pool *DML1SlabPool) bindLog(i int) {
	eOff := i * pool.cfg.EntryCap
	wOff := i * pool.wordsPerLog
	mOff := i * pool.mapCap
	var strSlice []byte
	if pool.cfg.StrCap > 0 {
		sOff := i * pool.cfg.StrCap
		strSlice = pool.strSlab[sOff : sOff : sOff+pool.cfg.StrCap]
	}
	rowBits := pool.rowBitsSlab[wOff : wOff+pool.wordsPerLog]
	tombs := pool.tombstonesSlab[wOff : wOff+pool.wordsPerLog]
	clear(rowBits)
	clear(tombs)
	pool.logs[i] = DML1PatchLog{
		gen:         1,
		poolSlot:    int32(i),
		entries:     pool.entriesSlab[eOff : eOff : eOff+pool.cfg.EntryCap],
		strArena:    strSlice,
		rowHasPatch: rowBits,
		tombstones:  tombs,
		patchedRows: pool.patchedRowsSlab[eOff : eOff : eOff+pool.cfg.EntryCap],
		rowMap:      pool.rowMapSlab[mOff : mOff+pool.mapCap],
		rowMask:     uint32(pool.mapCap - 1),
	}
}

// Acquire returns a reset pooled DML1PatchLog bound to (baseRows, colCount,
// baseSchemaHash) with 0 B/op, 0 allocs/op.
func (pool *DML1SlabPool) Acquire(baseRows uint32, colCount uint16, baseSchemaHash uint64) (*DML1PatchLog, error) {
	if pool == nil || colCount == 0 || int(colCount) > vpk1MaxCols || baseRows > pool.cfg.BaseRows {
		return nil, ErrDML1InvalidRow
	}
	pool.mu.Lock()
	if pool.freeCount == 0 {
		pool.mu.Unlock()
		return nil, ErrDML1PoolExhausted
	}
	slot := pool.freeRing[pool.head]
	pool.head++
	if pool.head == len(pool.freeRing) {
		pool.head = 0
	}
	pool.freeCount--
	pool.mu.Unlock()

	p := &pool.logs[slot]
	p.baseRows = baseRows
	p.colCount = colCount
	p.baseSchemaHash = baseSchemaHash
	p.Reset()
	return p, nil
}

// Release clears p and returns it to pool's fixed ring with 0 B/op, 0 allocs/op.
// If p ever grew past its slab slice during a burst, Release restores the
// original contiguous slab binding so steady-state heap usage never drifts.
func (pool *DML1SlabPool) Release(p *DML1PatchLog) {
	if pool == nil || p == nil || p.poolSlot < 0 || int(p.poolSlot) >= len(pool.logs) {
		return
	}
	slot := int(p.poolSlot)
	p.Reset()
	// Re-bind to contiguous slab if a burst outgrew initial capacity or resliced bitmaps.
	if cap(p.entries) != pool.cfg.EntryCap ||
		cap(p.patchedRows) != pool.cfg.EntryCap ||
		len(p.rowMap) != pool.mapCap ||
		len(p.rowHasPatch) != pool.wordsPerLog ||
		len(p.tombstones) != pool.wordsPerLog ||
		(pool.cfg.StrCap > 0 && cap(p.strArena) != pool.cfg.StrCap) {
		pool.bindLog(slot)
	}
	p.baseRows = 0
	p.colCount = 0
	p.baseSchemaHash = 0

	pool.mu.Lock()
	pool.freeRing[pool.tail] = slot
	pool.tail++
	if pool.tail == len(pool.freeRing) {
		pool.tail = 0
	}
	pool.freeCount++
	pool.mu.Unlock()
}

// Len returns the total number of differential patch entries.
func (p *DML1PatchLog) Len() int {
	if p == nil {
		return 0
	}
	return len(p.entries)
}

// PatchedRowCount returns the number of distinct rowIDs carrying patches (K).
func (p *DML1PatchLog) PatchedRowCount() int {
	if p == nil {
		return 0
	}
	return len(p.patchedRows)
}

// HasAnyDelete reports whether any Delete entry has been appended.
func (p *DML1PatchLog) HasAnyDelete() bool {
	return p != nil && p.hasDelete
}

// BaseRows returns the row count of the immutable base leaf.
func (p *DML1PatchLog) BaseRows() uint32 {
	if p == nil {
		return 0
	}
	return p.baseRows
}

// SchemaHash returns the base leaf's schema hash.
func (p *DML1PatchLog) SchemaHash() uint64 {
	if p == nil {
		return 0
	}
	return p.baseSchemaHash
}

// Clean reports whether p is nil or contains zero patch entries.
func (p *DML1PatchLog) Clean() bool {
	return p == nil || len(p.entries) == 0
}

func (p *DML1PatchLog) rehashRowMap(newCap int) {
	if newCap < 64 {
		newCap = 64
	}
	next := make([]dml1RowSlot, newCap)
	mask := uint32(newCap - 1)
	gen := p.gen
	for _, sl := range p.rowMap {
		if sl.gen != gen {
			continue
		}
		pos := (sl.rowID * dml1HashMul) & mask
		for next[pos].gen == gen {
			pos = (pos + 1) & mask
		}
		next[pos] = sl
	}
	p.rowMap = next
	p.rowMask = mask
}

func (p *DML1PatchLog) growRowMap() {
	p.rehashRowMap(len(p.rowMap) * 2)
}

func (p *DML1PatchLog) lookupHead(rowID uint32) int32 {
	pos := (rowID * dml1HashMul) & p.rowMask
	gen := p.gen
	for {
		sl := p.rowMap[pos]
		if sl.gen != gen {
			return -1
		}
		if sl.rowID == rowID {
			return sl.head
		}
		pos = (pos + 1) & p.rowMask
	}
}

func (p *DML1PatchLog) appendEntry(rowID uint32, colID uint16, txID uint64, op DML1Op, val uint64) error {
	if rowID >= p.baseRows {
		return ErrDML1InvalidRow
	}
	if op != DML1OpDelete && op != DML1OpRestore && colID >= p.colCount {
		return ErrDML1InvalidRow
	}
	if len(p.entries) > 0 && txID < p.lastTxID {
		return ErrDML1NonMonotonicTx
	}
	if (p.rowCount+1)*2 > len(p.rowMap) {
		p.growRowMap()
	}
	idx := int32(len(p.entries))
	pos := (rowID * dml1HashMul) & p.rowMask
	gen := p.gen
	var prev int32 = -1
	for {
		sl := p.rowMap[pos]
		if sl.gen != gen {
			p.rowMap[pos] = dml1RowSlot{rowID: rowID, head: idx, gen: gen}
			p.rowCount++
			p.patchedRows = append(p.patchedRows, rowID)
			p.rowHasPatch[rowID>>6] |= uint64(1) << (rowID & 63)
			break
		}
		if sl.rowID == rowID {
			prev = sl.head
			p.rowMap[pos].head = idx
			break
		}
		pos = (pos + 1) & p.rowMask
	}
	p.entries = append(p.entries, DML1Entry{
		txID:  txID,
		val:   val,
		rowID: rowID,
		prev:  prev,
		colID: colID,
		op:    op,
	})
	p.lastTxID = txID
	if op == DML1OpDelete {
		p.hasDelete = true
		p.tombstones[rowID>>6] |= uint64(1) << (rowID & 63)
	} else if op == DML1OpRestore {
		p.tombstones[rowID>>6] &^= uint64(1) << (rowID & 63)
	}
	return nil
}

// UpdateInt64 appends an O(1) MVCC int64 column update for rowID at txID.
func (p *DML1PatchLog) UpdateInt64(rowID uint32, colID uint16, txID uint64, val int64) error {
	return p.appendEntry(rowID, colID, txID, DML1OpSetInt64, uint64(val))
}

// UpdateFloat64 appends an O(1) MVCC float64 column update for rowID at txID.
func (p *DML1PatchLog) UpdateFloat64(rowID uint32, colID uint16, txID uint64, val float64) error {
	return p.appendEntry(rowID, colID, txID, DML1OpSetFloat64, math.Float64bits(val))
}

// UpdateBool appends an O(1) MVCC bool column update for rowID at txID.
func (p *DML1PatchLog) UpdateBool(rowID uint32, colID uint16, txID uint64, val bool) error {
	var u uint64
	if val {
		u = 1
	}
	return p.appendEntry(rowID, colID, txID, DML1OpSetBool, u)
}

// UpdateBytes appends an O(1) MVCC byte/string column update for rowID at txID.
func (p *DML1PatchLog) UpdateBytes(rowID uint32, colID uint16, txID uint64, val []byte) error {
	if uint64(len(p.strArena)) > math.MaxUint32 || uint64(len(val)) > math.MaxUint32-uint64(len(p.strArena)) {
		return ErrDML1Corrupt
	}
	off := uint64(len(p.strArena))
	ln := uint64(len(val))
	packed := off | (ln << 32)
	if err := p.appendEntry(rowID, colID, txID, DML1OpSetBytes, packed); err != nil {
		return err
	}
	p.strArena = append(p.strArena, val...)
	return nil
}

// UpdateNull appends an O(1) MVCC NULL column update for rowID at txID.
func (p *DML1PatchLog) UpdateNull(rowID uint32, colID uint16, txID uint64) error {
	return p.appendEntry(rowID, colID, txID, DML1OpSetNull, 0)
}

// Delete appends an O(1) MVCC row tombstone for rowID at txID.
func (p *DML1PatchLog) Delete(rowID uint32, txID uint64) error {
	return p.appendEntry(rowID, 0, txID, DML1OpDelete, 0)
}

// Restore appends an O(1) MVCC row resurrection marker (used for
// delete-then-reinsert at a higher txID). Emit Restore before setting the new
// row's column values at the same txID so pre-delete patches never leak through.
func (p *DML1PatchLog) Restore(rowID uint32, txID uint64) error {
	return p.appendEntry(rowID, 0, txID, DML1OpRestore, 0)
}

// IsDeletedAt reports whether rowID is deleted in snapshot snapTxID.
// Unpatched rows skip hash probing with a single bit test (0 allocs).
func (p *DML1PatchLog) IsDeletedAt(rowID uint32, snapTxID uint64) bool {
	if p == nil || len(p.entries) == 0 || !p.hasDelete || rowID >= p.baseRows {
		return false
	}
	if p.rowHasPatch[rowID>>6]&(uint64(1)<<(rowID&63)) == 0 {
		return false
	}
	for idx := p.lookupHead(rowID); idx >= 0; idx = p.entries[idx].prev {
		e := &p.entries[idx]
		if e.txID > snapTxID {
			continue
		}
		if e.op == DML1OpDelete {
			return true
		}
		if e.op == DML1OpRestore {
			return false
		}
	}
	return false
}

// resolveCol walks the rowID's version chain newest-first and returns:
//   - alive: false if deleted at snapTxID
//   - found: true if a visible column patch overrides base
//   - entry: pointer to the winning patch entry when found
func (p *DML1PatchLog) resolveCol(rowID uint32, colID uint16, snapTxID uint64) (alive bool, found bool, entry *DML1Entry) {
	if p == nil || len(p.entries) == 0 || rowID >= p.baseRows {
		return true, false, nil
	}
	if p.rowHasPatch[rowID>>6]&(uint64(1)<<(rowID&63)) == 0 {
		return true, false, nil
	}
	for idx := p.lookupHead(rowID); idx >= 0; idx = p.entries[idx].prev {
		e := &p.entries[idx]
		if e.txID > snapTxID {
			continue
		}
		if e.op == DML1OpDelete {
			return false, false, nil
		}
		if e.op == DML1OpRestore {
			// Stop before pre-delete updates; caller sees base or newer writes.
			return true, found, entry
		}
		if !found && e.colID == colID {
			found = true
			entry = e
			if !p.hasDelete {
				return true, true, entry
			}
		}
	}
	return true, found, entry
}

// GetInt64 returns (alive, value, nonNull) for (col, row) at snapshot snapTxID.
// Zero allocations. Unpatched rows take a single bit test straight to base.
func (p *DML1PatchLog) GetInt64(base *VPK1View, col, row int, snapTxID uint64) (alive bool, val int64, valid bool) {
	if p == nil || len(p.entries) == 0 {
		v, ok := base.GetInt64(col, row)
		return true, v, ok
	}
	alive, found, e := p.resolveCol(uint32(row), uint16(col), snapTxID)
	if !alive {
		return false, 0, false
	}
	if !found {
		v, ok := base.GetInt64(col, row)
		return true, v, ok
	}
	if e.op == DML1OpSetNull || e.op != DML1OpSetInt64 {
		return true, 0, false
	}
	return true, int64(e.val), true
}

// GetFloat64 returns (alive, value, nonNull) for (col, row) at snapshot snapTxID.
func (p *DML1PatchLog) GetFloat64(base *VPK1View, col, row int, snapTxID uint64) (alive bool, val float64, valid bool) {
	if p == nil || len(p.entries) == 0 {
		v, ok := base.GetFloat64(col, row)
		return true, v, ok
	}
	alive, found, e := p.resolveCol(uint32(row), uint16(col), snapTxID)
	if !alive {
		return false, 0, false
	}
	if !found {
		v, ok := base.GetFloat64(col, row)
		return true, v, ok
	}
	if e.op == DML1OpSetNull || e.op != DML1OpSetFloat64 {
		return true, 0, false
	}
	return true, math.Float64frombits(e.val), true
}

// GetBool returns (alive, value, nonNull) for (col, row) at snapshot snapTxID.
func (p *DML1PatchLog) GetBool(base *VPK1View, col, row int, snapTxID uint64) (alive bool, val bool, valid bool) {
	if p == nil || len(p.entries) == 0 {
		v, ok := base.GetBool(col, row)
		return true, v, ok
	}
	alive, found, e := p.resolveCol(uint32(row), uint16(col), snapTxID)
	if !alive {
		return false, false, false
	}
	if !found {
		v, ok := base.GetBool(col, row)
		return true, v, ok
	}
	if e.op == DML1OpSetNull || e.op != DML1OpSetBool {
		return true, false, false
	}
	return true, e.val != 0, true
}

// GetStringInto appends the visible byte/string value for (col, row) at
// snapshot snapTxID into dst and returns (alive, out, nonNull). Zero allocs warm.
func (p *DML1PatchLog) GetStringInto(base *VPK1View, col, row int, snapTxID uint64, dst []byte) (alive bool, out []byte, valid bool) {
	if p == nil || len(p.entries) == 0 {
		s, ok := base.GetStringInto(col, row, dst)
		return true, s, ok
	}
	alive, found, e := p.resolveCol(uint32(row), uint16(col), snapTxID)
	if !alive {
		return false, dst, false
	}
	if !found {
		s, ok := base.GetStringInto(col, row, dst)
		return true, s, ok
	}
	if e.op == DML1OpSetNull || e.op != DML1OpSetBytes {
		return true, dst, false
	}
	off := uint32(e.val)
	ln := uint32(e.val >> 32)
	out = append(dst, p.strArena[off:off+ln]...)
	return true, out, true
}

// FilterSumInt64 executes an O(K) delta-compensated OLAP range aggregation:
//
//	base.FilterSumInt64(filterCol, lo, hi, sumCol) + Δ(visible patched rows)
//
// When p is nil or clean, it delegates directly to base.FilterSumInt64 with zero
// overhead. Matches VPK1View.FilterSumInt64 NULL semantics bit-for-bit (count
// increments only when both filterCol matches [lo, hi] and sumCol is non-NULL).
// Strictly 0 B/op, 0 allocs/op warm.
func (p *DML1PatchLog) FilterSumInt64(base *VPK1View, filterCol int, lo, hi int64, sumCol int, snapTxID uint64) (count int64, sum int64) {
	count, sum = base.FilterSumInt64(filterCol, lo, hi, sumCol)
	if p == nil || len(p.entries) == 0 || lo > hi {
		return count, sum
	}
	for _, r := range p.patchedRows {
		row := int(r)
		baseFV, baseFOK := base.GetInt64(filterCol, row)
		if baseFOK && baseFV >= lo && baseFV <= hi {
			if baseSV, baseSOK := base.GetInt64(sumCol, row); baseSOK {
				count--
				sum -= baseSV
			}
		}
		alive, visFV, visFOK := p.GetInt64(base, filterCol, row, snapTxID)
		if !alive || !visFOK || visFV < lo || visFV > hi {
			continue
		}
		_, visSV, visSOK := p.GetInt64(base, sumCol, row, snapTxID)
		if visSOK {
			count++
			sum += visSV
		}
	}
	return count, sum
}

// MarshalAppend serializes p into a self-describing, Castagnoli CRC32C-checked
// DML1 binary patch log (24 B per patch entry + string delta arena).
func (p *DML1PatchLog) MarshalAppend(dst []byte) ([]byte, error) {
	if p == nil {
		return nil, ErrDML1Corrupt
	}
	if uint64(len(p.entries)) > math.MaxUint32 || uint64(len(p.strArena)) > math.MaxUint32 {
		return nil, ErrDML1Corrupt
	}
	entryBytes := len(p.entries) * dml1RecSize
	payloadLen := entryBytes + len(p.strArena)
	start := len(dst)
	dst = slices.Grow(dst, dml1HdrLen+payloadLen)[:start+dml1HdrLen+payloadLen]
	hdr := dst[start : start+dml1HdrLen]
	hdr[0] = dml1Magic0
	hdr[1] = dml1Magic1
	hdr[2] = dml1Magic2
	hdr[3] = dml1Magic3
	hdr[4] = dml1Version
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], p.colCount)
	binary.LittleEndian.PutUint32(hdr[8:12], p.baseRows)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(p.entries)))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(p.strArena)))
	binary.LittleEndian.PutUint64(hdr[20:28], p.baseSchemaHash)

	pos := start + dml1HdrLen
	for i := range p.entries {
		e := &p.entries[i]
		binary.LittleEndian.PutUint64(dst[pos:pos+8], e.txID)
		binary.LittleEndian.PutUint64(dst[pos+8:pos+16], e.val)
		binary.LittleEndian.PutUint32(dst[pos+16:pos+20], e.rowID)
		binary.LittleEndian.PutUint16(dst[pos+20:pos+22], e.colID)
		dst[pos+22] = uint8(e.op)
		dst[pos+23] = e.flags
		pos += dml1RecSize
	}
	pos += copy(dst[pos:pos+len(p.strArena)], p.strArena)

	sum := dml1CRC32(hdr[:dml1CRCOffset], dst[start+dml1HdrLen:pos])
	binary.LittleEndian.PutUint32(hdr[dml1CRCOffset:dml1HdrLen], sum)
	return dst, nil
}

// UnmarshalDML1 strictly validates a DML1 buffer (magic, version, reserved
// bytes, optional expectedSchemaHash, overflow-safe sizes, Castagnoli CRC32C
// across header prefix + payload, and every entry's row/col/op/tx/string bounds)
// and rebuilds an owned pointer-free DML1PatchLog.
func UnmarshalDML1(src []byte, expectedSchemaHash uint64) (*DML1PatchLog, error) {
	colCount, baseRows, entryCount, strLen, schemaHash, err := validateDML1Header(src, expectedSchemaHash)
	if err != nil {
		return nil, err
	}
	p, err := NewDML1PatchLog(baseRows, colCount, schemaHash)
	if err != nil {
		return nil, err
	}
	p.Reserve(int(entryCount), int(strLen))
	if err := decodeDML1PayloadInto(src, entryCount, strLen, p); err != nil {
		return nil, err
	}
	return p, nil
}

// UnmarshalDML1Into validates and decodes src into reusable dst with 0 B/op,
// 0 allocs/op when dst is pre-sized (e.g. from DML1SlabPool or Reserve).
func UnmarshalDML1Into(src []byte, expectedSchemaHash uint64, dst *DML1PatchLog) error {
	if dst == nil {
		return ErrDML1Corrupt
	}
	colCount, baseRows, entryCount, strLen, schemaHash, err := validateDML1Header(src, expectedSchemaHash)
	if err != nil {
		return err
	}
	words := int((uint64(baseRows) + 63) / 64)
	if cap(dst.rowHasPatch) < words {
		dst.rowHasPatch = make([]uint64, words)
	} else {
		dst.rowHasPatch = dst.rowHasPatch[:words]
	}
	if cap(dst.tombstones) < words {
		dst.tombstones = make([]uint64, words)
	} else {
		dst.tombstones = dst.tombstones[:words]
	}
	dst.baseRows = baseRows
	dst.colCount = colCount
	dst.baseSchemaHash = schemaHash
	dst.Reset()
	if err := decodeDML1PayloadInto(src, entryCount, strLen, dst); err != nil {
		dst.Reset()
		return err
	}
	return nil
}

func validateDML1Header(src []byte, expectedSchemaHash uint64) (colCount uint16, baseRows uint32, entryCount uint64, strLen uint64, schemaHash uint64, err error) {
	if len(src) < dml1HdrLen ||
		src[0] != dml1Magic0 || src[1] != dml1Magic1 || src[2] != dml1Magic2 || src[3] != dml1Magic3 ||
		src[4] != dml1Version || src[5] != 0 {
		return 0, 0, 0, 0, 0, ErrDML1Corrupt
	}
	colCount = binary.LittleEndian.Uint16(src[6:8])
	baseRows = binary.LittleEndian.Uint32(src[8:12])
	entryCount = uint64(binary.LittleEndian.Uint32(src[12:16]))
	strLen = uint64(binary.LittleEndian.Uint32(src[16:20]))
	schemaHash = binary.LittleEndian.Uint64(src[20:28])
	wantCRC := binary.LittleEndian.Uint32(src[dml1CRCOffset:dml1HdrLen])

	if colCount == 0 || int(colCount) > vpk1MaxCols || int(baseRows) > vpk1MaxRows {
		return 0, 0, 0, 0, 0, ErrDML1Corrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return 0, 0, 0, 0, 0, ErrDML1SchemaMismatch
	}
	if entryCount > math.MaxUint64/dml1RecSize {
		return 0, 0, 0, 0, 0, ErrDML1Corrupt
	}
	entriesBytes := entryCount * dml1RecSize
	rem := uint64(len(src) - dml1HdrLen)
	if entriesBytes > rem || strLen != rem-entriesBytes {
		return 0, 0, 0, 0, 0, ErrDML1Corrupt
	}
	payload := src[dml1HdrLen:]
	if dml1CRC32(src[:dml1CRCOffset], payload) != wantCRC {
		return 0, 0, 0, 0, 0, ErrDML1Corrupt
	}
	return colCount, baseRows, entryCount, strLen, schemaHash, nil
}

func decodeDML1PayloadInto(src []byte, entryCount, strLen uint64, p *DML1PatchLog) error {
	payload := src[dml1HdrLen:]
	entriesBytes := entryCount * dml1RecSize
	p.strArena = append(p.strArena, payload[entriesBytes:]...)

	pos := 0
	for range int(entryCount) {
		txID := binary.LittleEndian.Uint64(payload[pos : pos+8])
		val := binary.LittleEndian.Uint64(payload[pos+8 : pos+16])
		rowID := binary.LittleEndian.Uint32(payload[pos+16 : pos+20])
		colID := binary.LittleEndian.Uint16(payload[pos+20 : pos+22])
		op := DML1Op(payload[pos+22])
		flags := payload[pos+23]
		pos += dml1RecSize

		if !op.valid() || flags != 0 || rowID >= p.baseRows {
			return ErrDML1Corrupt
		}
		if op == DML1OpDelete || op == DML1OpRestore {
			if colID != 0 {
				return ErrDML1Corrupt
			}
		} else if colID >= p.colCount {
			return ErrDML1Corrupt
		}
		if op == DML1OpSetBytes {
			off := uint64(uint32(val))
			ln := uint64(uint32(val >> 32))
			if off > strLen || ln > strLen-off {
				return ErrDML1Corrupt
			}
		}
		if err := p.appendEntry(rowID, colID, txID, op, val); err != nil {
			return err
		}
	}
	return nil
}

// CompactToVPK1Into materializes base + visible patches at snapTxID into a
// clean, tombstone-free, compressed VPK1 leaf via EncodeVPK1Into.
func (p *DML1PatchLog) CompactToVPK1Into(
	base *VPK1View,
	schema VPK1Schema,
	hasSortedIntPK bool,
	snapTxID uint64,
	dst []byte,
	sc *VPK1EncodeScratch,
) (out []byte, liveRows int, err error) {
	if base == nil || len(schema.Cols) != base.ColCount() {
		return nil, 0, ErrVPK1InvalidInput
	}
	if p != nil && p.baseSchemaHash != 0 && p.baseSchemaHash != schema.Hash() {
		return nil, 0, ErrDML1SchemaMismatch
	}
	nRows := base.Rows()
	nCols := base.ColCount()
	cols := make([]VPK1ColumnInput, nCols)
	for c := range nCols {
		switch schema.Cols[c].Kind {
		case VPK1Int64:
			cols[c].Ints = make([]int64, 0, nRows)
		case VPK1Float64:
			cols[c].Floats = make([]float64, 0, nRows)
		case VPK1Bool:
			cols[c].Bools = make([]bool, 0, nRows)
		case VPK1String:
			cols[c].Strings = make([][]byte, 0, nRows)
		}
		cols[c].Valid = make([]bool, 0, nRows)
	}
	var strBuf []byte
	strColBufs := make([][][2]int, nCols)

	for r := range nRows {
		if p != nil && p.IsDeletedAt(uint32(r), snapTxID) {
			continue
		}
		liveRows++
		for c := range nCols {
			switch schema.Cols[c].Kind {
			case VPK1Int64:
				_, v, ok := p.GetInt64(base, c, r, snapTxID)
				cols[c].Ints = append(cols[c].Ints, v)
				cols[c].Valid = append(cols[c].Valid, ok)
			case VPK1Float64:
				_, v, ok := p.GetFloat64(base, c, r, snapTxID)
				cols[c].Floats = append(cols[c].Floats, v)
				cols[c].Valid = append(cols[c].Valid, ok)
			case VPK1Bool:
				_, v, ok := p.GetBool(base, c, r, snapTxID)
				cols[c].Bools = append(cols[c].Bools, v)
				cols[c].Valid = append(cols[c].Valid, ok)
			case VPK1String:
				start := len(strBuf)
				var ok bool
				_, strBuf, ok = p.GetStringInto(base, c, r, snapTxID, strBuf)
				strColBufs[c] = append(strColBufs[c], [2]int{start, len(strBuf)})
				cols[c].Valid = append(cols[c].Valid, ok)
			}
		}
	}
	for c := range nCols {
		if schema.Cols[c].Kind == VPK1String {
			bs := make([][]byte, liveRows)
			for i, rg := range strColBufs[c] {
				if cols[c].Valid[i] {
					bs[i] = strBuf[rg[0]:rg[1]]
				}
			}
			cols[c].Strings = bs
		}
	}
	if sc == nil {
		sc = &VPK1EncodeScratch{}
	}
	out, err = EncodeVPK1Into(dst, schema, hasSortedIntPK, cols, sc)
	if err != nil {
		return nil, 0, err
	}
	return out, liveRows, nil
}
