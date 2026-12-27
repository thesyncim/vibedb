package store

import (
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/paxblock"
)

// InMemStripeSize is the L1-resident row count per columnar micro-stripe.
const InMemStripeSize = 1024

const (
	inMemStripeShift = 10
	inMemStripeMask  = InMemStripeSize - 1
	inMemBitWords    = InMemStripeSize / 64 // 16 uint64 words = 128 B
)

// InMemColKind identifies the physical typed encoding of an in-memory column.
type InMemColKind uint8

const (
	InMemColInt64 InMemColKind = iota + 1
	InMemColFloat64
	InMemColBool
	InMemColDictString
)

// InMemSchema defines the columns and optional primary-key column index of an
// InMemColumnarTable.
type InMemSchema struct {
	Cols  []InMemColSpec
	PKCol int // -1 if no int64 primary key index
}

// InMemColSpec describes one column in an InMemSchema.
type InMemColSpec struct {
	Name string
	Kind InMemColKind
}

var (
	// ErrInMemInvalidSchema is returned when an InMemSchema has invalid columns or PK.
	ErrInMemInvalidSchema = errors.New("store: invalid in-memory columnar schema")
	// ErrInMemDuplicatePK is returned when building an index with duplicate PK values.
	ErrInMemDuplicatePK = errors.New("store: duplicate int64 primary key in in-memory columnar table")
	// ErrInMemColMismatch is returned when an accessor targets the wrong column kind or index.
	ErrInMemColMismatch = errors.New("store: in-memory columnar column mismatch")
)

// InMemSnapshot is an immutable published snapshot of an InMemColumnarTable.
// Readers access it wait-free with zero mutexes and zero allocations.
type InMemSnapshot struct {
	schema       InMemSchema
	colSlot      []int // column index -> typed slice index within stripe
	stripes      []inMemStripe
	pkIndex      inMemSwissIndex
	totalRows    uint64
	liveRows     uint64
	rawJSONBytes uint64
}

// InMemStats reports memory efficiency vs equivalent raw JSON encoding.
type InMemStats struct {
	Rows             uint64
	LiveRows         uint64
	Stripes          int
	DataBytes        int64
	IndexBytes       int64
	TotalBytes       int64
	RawJSONBytes     uint64
	CompressionRatio float64
}

// Stats computes exact in-memory footprint and compression ratio vs raw JSON.
func (snap *InMemSnapshot) Stats() InMemStats {
	if snap == nil {
		return InMemStats{}
	}
	var dataBytes int64
	for i := range snap.stripes {
		st := &snap.stripes[i]
		dataBytes += int64(inMemBitWords * 8)
		for j := range st.ints {
			dataBytes += int64(st.ints[j].byteSize())
		}
		for j := range st.floats {
			dataBytes += int64(len(st.floats[j].vals) * 8)
		}
		for range st.bools {
			dataBytes += int64(inMemBitWords * 8)
		}
		for j := range st.dicts {
			dataBytes += int64(st.dicts[j].byteSize())
		}
	}
	idxBytes := int64(len(snap.pkIndex.groups)*inMemSwissGroupSize + len(snap.pkIndex.slots)*4)
	total := dataBytes + idxBytes
	ratio := 0.0
	if total > 0 && snap.rawJSONBytes > 0 {
		ratio = float64(snap.rawJSONBytes) / float64(total)
	}
	return InMemStats{
		Rows:             snap.totalRows,
		LiveRows:         snap.liveRows,
		Stripes:          len(snap.stripes),
		DataBytes:        dataBytes,
		IndexBytes:       idxBytes,
		TotalBytes:       total,
		RawJSONBytes:     snap.rawJSONBytes,
		CompressionRatio: ratio,
	}
}

// LookupInt64PK probes the SWAR SwissTable PK index wait-free with 0 B/0 allocs.
func (snap *InMemSnapshot) LookupInt64PK(pk int64) (uint32, bool) {
	if snap == nil || snap.schema.PKCol < 0 {
		return 0, false
	}
	pkSlot := snap.colSlot[snap.schema.PKCol]
	rowID, pos := snap.pkIndex.lookup(pk, snap, pkSlot)
	if pos < 0 {
		return 0, false
	}
	st := &snap.stripes[rowID>>inMemStripeShift]
	if !st.isLive(int(rowID & inMemStripeMask)) {
		return 0, false
	}
	return rowID, true
}

func (snap *InMemSnapshot) hasCell(col int, row uint64, kind InMemColKind) bool {
	return snap != nil && uint(col) < uint(len(snap.colSlot)) && row < snap.totalRows && snap.schema.Cols[col].Kind == kind
}

// GetInt64 decodes one int64 cell directly from its bit-packed FOR-delta stripe.
func (snap *InMemSnapshot) GetInt64(col int, rowID uint32) (int64, bool) {
	if !snap.hasCell(col, uint64(rowID), InMemColInt64) {
		return 0, false
	}
	st := &snap.stripes[rowID>>inMemStripeShift]
	row := int(rowID & inMemStripeMask)
	if !st.isLive(row) {
		return 0, false
	}
	return st.ints[snap.colSlot[col]].get(row)
}

// GetDictBytes returns a zero-copy view of one dictionary-encoded string cell.
func (snap *InMemSnapshot) GetDictBytes(col int, rowID uint32) ([]byte, bool) {
	if !snap.hasCell(col, uint64(rowID), InMemColDictString) {
		return nil, false
	}
	st := &snap.stripes[rowID>>inMemStripeShift]
	row := int(rowID & inMemStripeMask)
	if !st.isLive(row) {
		return nil, false
	}
	return st.dicts[snap.colSlot[col]].getBytes(row)
}

var _ colview.TableReader = (*InMemSnapshot)(nil)

func inMemColKindToView(k InMemColKind) colview.ColKind {
	switch k {
	case InMemColInt64:
		return colview.ColInt64
	case InMemColFloat64:
		return colview.ColFloat64
	case InMemColBool:
		return colview.ColBool
	case InMemColDictString:
		return colview.ColDictText
	default:
		return colview.ColInvalid
	}
}

// AsColView exposes snap through the shared zero-allocation colview.TableReader
// contract. Returns nil when snap is nil.
func (snap *InMemSnapshot) AsColView() colview.TableReader {
	if snap == nil {
		return nil
	}
	return snap
}

// ToPAXTable materializes live rows from snap into a self-morphing multi-block
// PAXTable backed by internal/paxblock (synchronously sealing full blocks).
func (snap *InMemSnapshot) ToPAXTable(blockRows int) (*PAXTable, error) {
	if snap == nil {
		return nil, ErrInMemInvalidSchema
	}
	tbl, err := NewPAXTableFromInMem(snap.schema, blockRows)
	if err != nil {
		return nil, err
	}
	nCols := len(snap.schema.Cols)
	row := make([]PAXCell, nCols)
	for r := range snap.Len() {
		si := r >> inMemStripeShift
		sr := r & inMemStripeMask
		if !snap.stripes[si].isLive(sr) {
			continue
		}
		for c, cs := range snap.schema.Cols {
			switch cs.Kind {
			case InMemColInt64:
				v, ok := snap.Int64(c, r)
				if !ok {
					row[c] = PAXNull(paxblock.ColInt64)
				} else {
					row[c] = PAXInt64(v)
				}
			case InMemColFloat64:
				v, ok := snap.Float64(c, r)
				if !ok {
					row[c] = PAXNull(paxblock.ColFloat64)
				} else {
					row[c] = PAXFloat64(v)
				}
			case InMemColBool:
				v, ok := snap.Bool(c, r)
				if !ok {
					row[c] = PAXNull(paxblock.ColBool)
				} else {
					row[c] = PAXBool(v)
				}
			case InMemColDictString:
				v, ok := snap.DictBytes(c, r)
				if !ok {
					row[c] = PAXNull(paxblock.ColBytes)
				} else {
					row[c] = PAXBytes(v)
				}
			}
		}
		if err := tbl.InsertRow(row); err != nil {
			return nil, err
		}
	}
	return tbl, nil
}

// Len returns the addressable row slot count of snap (including tombstones,
// which report IsNull == true and ok == false on typed reads).
func (snap *InMemSnapshot) Len() int {
	if snap == nil {
		return 0
	}
	if snap.totalRows > math.MaxInt {
		return math.MaxInt
	}
	return int(snap.totalRows)
}

// NumCols returns the number of columns in snap's schema.
func (snap *InMemSnapshot) NumCols() int {
	if snap == nil {
		return 0
	}
	return len(snap.schema.Cols)
}

// Kind returns the colview.ColKind for column col, or colview.ColInvalid if out
// of bounds.
func (snap *InMemSnapshot) Kind(col int) colview.ColKind {
	if snap == nil || col < 0 || col >= len(snap.schema.Cols) {
		return colview.ColInvalid
	}
	return inMemColKindToView(snap.schema.Cols[col].Kind)
}

// ColName returns the schema name for column col, or "" if out of bounds.
func (snap *InMemSnapshot) ColName(col int) string {
	if snap == nil || col < 0 || col >= len(snap.schema.Cols) {
		return ""
	}
	return snap.schema.Cols[col].Name
}

// IsNull reports whether (col, row) is NULL, deleted, or out of bounds.
func (snap *InMemSnapshot) IsNull(col, row int) bool {
	if snap == nil || col < 0 || col >= len(snap.colSlot) || row < 0 || uint64(row) >= snap.totalRows {
		return true
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return true
	}
	slot := snap.colSlot[col]
	switch snap.schema.Cols[col].Kind {
	case InMemColInt64:
		ic := &st.ints[slot]
		return !inMemValid(ic.allValid, &ic.validity, r)
	case InMemColFloat64:
		fc := &st.floats[slot]
		return !inMemValid(fc.allValid, &fc.validity, r)
	case InMemColBool:
		bc := &st.bools[slot]
		return !inMemValid(bc.allValid, &bc.validity, r)
	case InMemColDictString:
		dc := &st.dicts[slot]
		return !inMemValid(dc.allValid, &dc.validity, r)
	default:
		return true
	}
}

// Int64 reads one live, non-NULL int64 cell from snap.
func (snap *InMemSnapshot) Int64(col, row int) (int64, bool) {
	if !snap.hasCell(col, uint64(row), InMemColInt64) {
		return 0, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return 0, false
	}
	return st.ints[snap.colSlot[col]].get(r)
}

// Float64 reads one live, non-NULL float64 cell from snap.
func (snap *InMemSnapshot) Float64(col, row int) (float64, bool) {
	if !snap.hasCell(col, uint64(row), InMemColFloat64) {
		return 0, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return 0, false
	}
	fc := &st.floats[snap.colSlot[col]]
	if !inMemValid(fc.allValid, &fc.validity, r) {
		return 0, false
	}
	return fc.vals[r], true
}

// Bool reads one live, non-NULL bool cell from snap.
func (snap *InMemSnapshot) Bool(col, row int) (bool, bool) {
	if !snap.hasCell(col, uint64(row), InMemColBool) {
		return false, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return false, false
	}
	bc := &st.bools[snap.colSlot[col]]
	word := uint64(1) << uint(r&63)
	if !inMemValid(bc.allValid, &bc.validity, r) {
		return false, false
	}
	return bc.bits[r>>6]&word != 0, true
}

// DictBytes returns a zero-copy byte slice for one live, non-NULL dictionary
// text cell from snap.
func (snap *InMemSnapshot) DictBytes(col, row int) ([]byte, bool) {
	if !snap.hasCell(col, uint64(row), InMemColDictString) {
		return nil, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return nil, false
	}
	return st.dicts[snap.colSlot[col]].getBytes(r)
}

// InMemColumnarTable owns an atomically swapped immutable InMemSnapshot.
// Readers call Snapshot() with zero locks, zero cache-line writes, and zero
// heap allocations.
type InMemColumnarTable struct {
	schema InMemSchema
	mu     sync.Mutex
	snap   atomic.Pointer[InMemSnapshot]
}

// NewInMemColumnarTable validates schema and creates an empty table.
func NewInMemColumnarTable(schema InMemSchema) (*InMemColumnarTable, error) {
	if len(schema.Cols) == 0 || schema.PKCol < -1 || schema.PKCol >= len(schema.Cols) {
		return nil, ErrInMemInvalidSchema
	}
	if schema.PKCol >= 0 && schema.Cols[schema.PKCol].Kind != InMemColInt64 {
		return nil, ErrInMemInvalidSchema
	}
	cols := make([]InMemColSpec, len(schema.Cols))
	copy(cols, schema.Cols)
	return &InMemColumnarTable{schema: InMemSchema{Cols: cols, PKCol: schema.PKCol}}, nil
}

// Snapshot returns the current immutable snapshot via a single atomic load.
func (t *InMemColumnarTable) Snapshot() *InMemSnapshot {
	if t == nil {
		return nil
	}
	return t.snap.Load()
}

// Delete removes pk via copy-on-write snapshot publication without mutating any
// previously acquired snapshot.
func (t *InMemColumnarTable) Delete(pk int64) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.snap.Load()
	if cur == nil || cur.schema.PKCol < 0 {
		return false
	}
	pkSlot := cur.colSlot[cur.schema.PKCol]
	rowID, pos := cur.pkIndex.lookup(pk, cur, pkSlot)
	if pos < 0 {
		return false
	}
	si := int(rowID >> inMemStripeShift)
	row := int(rowID & inMemStripeMask)
	// Only the two bitmaps change. The row IDs and encoded column data
	// stay shared with readers of the previous snapshot.
	next := *cur
	next.pkIndex.groups = slices.Clone(cur.pkIndex.groups)
	next.pkIndex.groups[pos/inMemSwissGroupSize].ctrl[pos%inMemSwissGroupSize] = inMemSwissTombstone
	next.stripes = slices.Clone(cur.stripes)
	st := &next.stripes[si]
	if st.allLiv {
		for w := range inMemBitWords {
			st.live[w] = ^uint64(0)
		}
		st.allLiv = false
	}
	st.live[row>>6] &^= uint64(1) << uint(row&63)
	next.liveRows--
	t.snap.Store(&next)
	return true
}

// InMemColumnarBuilder encodes rows into compact FOR-delta / dict-encoded
// 1024-row stripes and publishes an immutable InMemSnapshot atomically.
type InMemColumnarBuilder struct {
	table   *InMemColumnarTable
	colSlot []int
	nInts   int
	nFloats int
	nBools  int
	nDicts  int

	rowsInStripe int
	totalRows    uint64
	rawJSONBytes uint64

	curInts      [][]int64
	curIntV      [][inMemBitWords]uint64
	curFloats    [][]float64
	curFloatV    [][inMemBitWords]uint64
	curBools     [][inMemBitWords]uint64
	curBoolV     [][inMemBitWords]uint64
	curDictArena [][]byte
	curDictOff   [][InMemStripeSize]uint32
	curDictLen   [][InMemStripeSize]uint32
	curDictV     [][inMemBitWords]uint64
	dictMap      *bytemap.Table[uint16]

	stripes []inMemStripe
	pkKeys  []int64
}

// NewBuilder initializes a builder targeting t.
func (t *InMemColumnarTable) NewBuilder() *InMemColumnarBuilder {
	b := &InMemColumnarBuilder{
		table:   t,
		colSlot: make([]int, len(t.schema.Cols)),
	}
	for i, c := range t.schema.Cols {
		switch c.Kind {
		case InMemColInt64:
			b.colSlot[i] = b.nInts
			b.nInts++
		case InMemColFloat64:
			b.colSlot[i] = b.nFloats
			b.nFloats++
		case InMemColBool:
			b.colSlot[i] = b.nBools
			b.nBools++
		case InMemColDictString:
			b.colSlot[i] = b.nDicts
			b.nDicts++
		}
	}
	b.curInts = make([][]int64, b.nInts)
	b.curIntV = make([][inMemBitWords]uint64, b.nInts)
	for i := range b.curInts {
		b.curInts[i] = make([]int64, InMemStripeSize)
	}
	b.curFloats = make([][]float64, b.nFloats)
	b.curFloatV = make([][inMemBitWords]uint64, b.nFloats)
	for i := range b.curFloats {
		b.curFloats[i] = make([]float64, InMemStripeSize)
	}
	b.curBools = make([][inMemBitWords]uint64, b.nBools)
	b.curBoolV = make([][inMemBitWords]uint64, b.nBools)
	b.curDictArena = make([][]byte, b.nDicts)
	b.curDictOff = make([][InMemStripeSize]uint32, b.nDicts)
	b.curDictLen = make([][InMemStripeSize]uint32, b.nDicts)
	b.curDictV = make([][inMemBitWords]uint64, b.nDicts)
	if b.nDicts > 0 {
		b.dictMap = bytemap.NewTable[uint16](32)
	}
	return b
}

// SetInt64 sets an int64 value for the current pending row.
func (b *InMemColumnarBuilder) SetInt64(col int, v int64) {
	slot := b.colSlot[col]
	r := b.rowsInStripe
	b.curInts[slot][r] = v
	b.curIntV[slot][r>>6] |= uint64(1) << uint(r&63)
	if col == b.table.schema.PKCol {
		b.pkKeys = append(b.pkKeys, v)
	}
	b.rawJSONBytes += uint64(len(b.table.schema.Cols[col].Name) + 12)
}

// SetFloat64 sets a float64 value for the current pending row.
func (b *InMemColumnarBuilder) SetFloat64(col int, v float64) {
	slot := b.colSlot[col]
	r := b.rowsInStripe
	b.curFloats[slot][r] = v
	b.curFloatV[slot][r>>6] |= uint64(1) << uint(r&63)
	b.rawJSONBytes += uint64(len(b.table.schema.Cols[col].Name) + 14)
}

// SetBool sets a boolean value for the current pending row.
func (b *InMemColumnarBuilder) SetBool(col int, v bool) {
	slot := b.colSlot[col]
	r := b.rowsInStripe
	if v {
		b.curBools[slot][r>>6] |= uint64(1) << uint(r&63)
	}
	b.curBoolV[slot][r>>6] |= uint64(1) << uint(r&63)
	b.rawJSONBytes += uint64(len(b.table.schema.Cols[col].Name) + 8)
}

// SetDictBytes sets a string/bytes value for the current pending row.
func (b *InMemColumnarBuilder) SetDictBytes(col int, v []byte) {
	slot := b.colSlot[col]
	r := b.rowsInStripe
	arena := b.curDictArena[slot]
	if uint64(len(arena))+uint64(len(v)) > math.MaxUint32 {
		panic(bytemap.ErrArenaOverflow)
	}
	off := uint32(len(arena))
	b.curDictArena[slot] = append(arena, v...)
	b.curDictOff[slot][r] = off
	b.curDictLen[slot][r] = uint32(len(v))
	b.curDictV[slot][r>>6] |= uint64(1) << uint(r&63)
	b.rawJSONBytes += uint64(len(b.table.schema.Cols[col].Name) + len(v) + 6)
}

// CommitRow finalizes the current row and flushes the stripe when full.
func (b *InMemColumnarBuilder) CommitRow() {
	b.rowsInStripe++
	b.totalRows++
	if b.rowsInStripe == InMemStripeSize {
		b.flushStripe()
	}
}

func (b *InMemColumnarBuilder) flushStripe() {
	n := b.rowsInStripe
	if n == 0 {
		return
	}
	st := inMemStripe{
		rows:   uint16(n),
		allLiv: true,
		ints:   make([]inMemIntStripe, b.nInts),
		floats: make([]inMemFloatStripe, b.nFloats),
		bools:  make([]inMemBoolStripe, b.nBools),
		dicts:  make([]inMemDictStripe, b.nDicts),
	}
	for i := range b.nInts {
		st.ints[i] = encodeInMemIntStripe(b.curInts[i][:n], b.curIntV[i], n)
		clear(b.curIntV[i][:])
	}
	for i := range b.nFloats {
		st.floats[i] = encodeInMemFloatStripe(b.curFloats[i][:n], b.curFloatV[i])
		clear(b.curFloatV[i][:])
	}
	for i := range b.nBools {
		st.bools[i] = encodeInMemBoolStripe(b.curBools[i], b.curBoolV[i], n)
		clear(b.curBools[i][:])
		clear(b.curBoolV[i][:])
	}
	for i := range b.nDicts {
		st.dicts[i] = encodeInMemDictStripe(b.curDictArena[i], &b.curDictOff[i], &b.curDictLen[i], b.curDictV[i], n, b.dictMap)
		b.curDictArena[i] = b.curDictArena[i][:0]
		clear(b.curDictV[i][:])
	}
	b.stripes = append(b.stripes, st)
	b.rowsInStripe = 0
}

// Publish flushes any partial stripe, builds the pointer-free SwissTable PK
// index, and atomically swaps the table's snapshot.
func (b *InMemColumnarBuilder) Publish() (*InMemSnapshot, error) {
	b.flushStripe()
	var pkIdx inMemSwissIndex
	if b.table.schema.PKCol >= 0 {
		pkIdx = newInMemSwissIndex(len(b.pkKeys))
		for rowID, k := range b.pkKeys {
			if !pkIdx.insert(k, uint32(rowID), b.pkKeys) {
				return nil, ErrInMemDuplicatePK
			}
		}
	}
	snap := &InMemSnapshot{
		schema:       b.table.schema,
		colSlot:      b.colSlot,
		stripes:      b.stripes,
		pkIndex:      pkIdx,
		totalRows:    b.totalRows,
		liveRows:     b.totalRows,
		rawJSONBytes: b.rawJSONBytes,
	}
	b.table.mu.Lock()
	b.table.snap.Store(snap)
	b.table.mu.Unlock()
	return snap, nil
}
