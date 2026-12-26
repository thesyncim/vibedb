// Package paxblock implements self-morphing, L1-resident PAX micro-blocks
// that serve OLTP point primary-key lookups, OLAP vectorized scans, and
// zero-encode snapshot transfers from a single physical representation.
//
// Invariants:
//   - Zero background goroutines, zero VACUUM, zero unsafe.
//   - Hot mode uses pointer-free typed micro-stripes and a flat open-addressed
//     H2-tagged int64 primary-key index (0 GC pointers).
//   - Sealing transitions synchronously to an immutable PAX1 frame wrapping an
//     MDL-selected UCT1 compressed body (internal/codec), per-column min/max
//     zone maps, an optional BinaryFuse8 PK filter (internal/index), and dual
//     Castagnoli CRC32C checksums (internal/crc32c).
//   - Once sealed, a Block is immutable and safe for concurrent read-only use
//     (callers supply independent QueryScratch instances). Hot mutation is not
//     safe for concurrent use without external synchronization.
package paxblock

import (
	"errors"
	"math"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/index"
)

var nextBlockGen atomic.Uint64

const (
	// DefaultMaxRows is the default L1-resident micro-block row capacity.
	DefaultMaxRows = 1024
	// MaxRows is the hard row cap per micro-block (uint16 row slot addressing).
	MaxRows = 4096
	// MaxCols is the maximum number of columns in one micro-block.
	MaxCols = 32

	pkCtrlEmpty uint8 = 0x80
	noPKSlot          = uint16(0xffff)
)

var (
	// ErrInvalidSchema reports invalid column definitions, PK index, or row cap.
	ErrInvalidSchema = errors.New("paxblock: invalid block schema")
	// ErrBlockFull reports an append exceeding MaxRows capacity.
	ErrBlockFull = errors.New("paxblock: block is full")
	// ErrBlockSealed reports a mutation attempted on an immutable sealed block.
	ErrBlockSealed = errors.New("paxblock: block is sealed")
	// ErrDuplicatePK reports a duplicate primary key inserted into a block.
	ErrDuplicatePK = errors.New("paxblock: duplicate primary key")
	// ErrOutOfRange reports a column or row index outside block bounds.
	ErrOutOfRange = errors.New("paxblock: column or row index out of range")
	// ErrCorrupt reports a truncated, malformed, or CRC32C-failed PAX1 frame.
	ErrCorrupt = errors.New("paxblock: corrupt PAX1 block")
)

// ColKind identifies the logical type of one PAX micro-stripe.
type ColKind uint8

const (
	// ColInt64 stores signed 64-bit integers.
	ColInt64 ColKind = 1
	// ColFloat64 stores IEEE-754 float64 values.
	ColFloat64 ColKind = 2
	// ColBool stores boolean values.
	ColBool ColKind = 3
	// ColBytes stores dictionary-encoded variable-width byte slices.
	ColBytes ColKind = 4
)

func (k ColKind) valid() bool {
	return k >= ColInt64 && k <= ColBool || k == ColBytes
}

// ColSchema describes one column in a micro-block.
type ColSchema struct {
	Kind     ColKind
	Nullable bool
}

// ZoneMap stores exact per-column min/max bounds and null flags.
// All fields are scalar (zero GC pointers).
type ZoneMap struct {
	MinI64  int64
	MaxI64  int64
	MinF64  float64
	MaxF64  float64
	HasNull bool
	AllNull bool
	Valid   bool
}

type bytesCol struct {
	codes     []uint32
	dictOffs  []uint32 // len = dictCount + 1
	dictData  []byte
	dictCtrl  []uint8
	dictHash  []uint32
	dictIdx   []uint32
	dictMask  uint64
	dictCount int
}

func (bc *bytesCol) init(maxRows int) {
	if bc.dictOffs == nil {
		bc.dictOffs = make([]uint32, 1, 64)
		bc.dictOffs[0] = 0
	} else {
		bc.dictOffs = bc.dictOffs[:1]
		bc.dictOffs[0] = 0
	}
	bc.dictData = bc.dictData[:0]
	bc.dictCount = 0
	bc.codes = bc.codes[:0]
	sz := 64
	for sz < maxRows/2 {
		sz <<= 1
	}
	if cap(bc.dictCtrl) < sz {
		bc.dictCtrl = make([]uint8, sz)
		bc.dictHash = make([]uint32, sz)
		bc.dictIdx = make([]uint32, sz)
	} else {
		bc.dictCtrl = bc.dictCtrl[:sz]
		bc.dictHash = bc.dictHash[:sz]
		bc.dictIdx = bc.dictIdx[:sz]
	}
	for i := range bc.dictCtrl {
		bc.dictCtrl[i] = pkCtrlEmpty
	}
	bc.dictMask = uint64(sz - 1)
}

func (bc *bytesCol) bytesAt(code uint32) []byte {
	return bc.dictData[bc.dictOffs[code]:bc.dictOffs[code+1]]
}

func hashBytes64(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func (bc *bytesCol) growDictTable() {
	newCap := len(bc.dictCtrl) * 2
	ctrl := make([]uint8, newCap)
	hashes := make([]uint32, newCap)
	idxs := make([]uint32, newCap)
	for i := range ctrl {
		ctrl[i] = pkCtrlEmpty
	}
	mask := uint64(newCap - 1)
	for i, c := range bc.dictCtrl {
		if c == pkCtrlEmpty {
			continue
		}
		idx := bc.dictIdx[i]
		// Re-hash using exact bytes for full 64-bit spread.
		fh := hashBytes64(bc.bytesAt(idx))
		h2 := uint8(fh >> 57)
		pos := fh & mask
		for ctrl[pos] != pkCtrlEmpty {
			pos = (pos + 1) & mask
		}
		ctrl[pos] = h2
		hashes[pos] = uint32(fh)
		idxs[pos] = idx
	}
	bc.dictCtrl = ctrl
	bc.dictHash = hashes
	bc.dictIdx = idxs
	bc.dictMask = mask
}

func (bc *bytesCol) intern(b []byte) uint32 {
	if (bc.dictCount+1)*4 >= len(bc.dictCtrl)*3 {
		bc.growDictTable()
	}
	h := hashBytes64(b)
	h2 := uint8(h >> 57)
	pos := h & bc.dictMask
	for {
		c := bc.dictCtrl[pos]
		if c == pkCtrlEmpty {
			code := uint32(bc.dictCount)
			bc.dictData = append(bc.dictData, b...)
			bc.dictOffs = append(bc.dictOffs, uint32(len(bc.dictData)))
			bc.dictCtrl[pos] = h2
			bc.dictHash[pos] = uint32(h)
			bc.dictIdx[pos] = code
			bc.dictCount++
			return code
		}
		if c == h2 && bc.dictHash[pos] == uint32(h) {
			code := bc.dictIdx[pos]
			cur := bc.bytesAt(code)
			if len(cur) == len(b) && string(cur) == string(b) {
				return code
			}
		}
		pos = (pos + 1) & bc.dictMask
	}
}

// Block is a single self-morphing PAX micro-block supporting hot mutable OLTP
// inserts/lookups/scans and synchronous sealing into an immutable compressed
// UCT1 PAX1 image.
type Block struct {
	schema  []ColSchema
	pkCol   int
	maxRows int
	rows    int
	sealed  bool

	// Hot typed micro-stripes (direct slices for exprjit).
	ints   [][]int64
	floats [][]float64
	bools  [][]bool
	bytes  []bytesCol
	nulls  [][]uint64 // LSB-first 64-bit word mask (1 = NULL)

	// Open-addressed H2-tagged int64 PK index (0 GC pointers).
	pkCtrl []uint8
	pkKeys []int64
	pkSlot []uint16
	pkMask uint64

	// Exact per-column zone maps (kept updated on hot writes and embedded in PAX1).
	zones [MaxCols]ZoneMap

	// Sealed immutable state.
	sealedRaw   []byte
	uctSlice    []byte
	gen         uint64
	pkFilter    index.BinaryFuse8
	hasPKFilter bool
	hasPostings bool
	postingCols []uint8
	postingOffs []uint32
	postingRows []uint16
}

func pkMix(k int64) uint64 {
	u := uint64(k)
	u ^= u >> 30
	u *= 0xbf58476d1ce4e5b9
	u ^= u >> 27
	u *= 0x94d049bb133111eb
	return u ^ (u >> 31)
}

func nextPow2(n int) int {
	p := 16
	for p < n {
		p <<= 1
	}
	return p
}

// NewBlock allocates a hot mutable PAX micro-block for schema and primary key
// column index pkCol (-1 if no primary key index is needed).
func NewBlock(schema []ColSchema, pkCol, maxRows int) (*Block, error) {
	if len(schema) == 0 || len(schema) > MaxCols {
		return nil, ErrInvalidSchema
	}
	if maxRows <= 0 {
		maxRows = DefaultMaxRows
	}
	if maxRows > MaxRows {
		return nil, ErrInvalidSchema
	}
	if pkCol < -1 || pkCol >= len(schema) {
		return nil, ErrInvalidSchema
	}
	if pkCol >= 0 && schema[pkCol].Kind != ColInt64 {
		return nil, ErrInvalidSchema
	}
	for _, cs := range schema {
		if !cs.Kind.valid() {
			return nil, ErrInvalidSchema
		}
	}

	nCols := len(schema)
	b := &Block{
		schema:  append([]ColSchema(nil), schema...),
		pkCol:   pkCol,
		maxRows: maxRows,
		ints:    make([][]int64, nCols),
		floats:  make([][]float64, nCols),
		bools:   make([][]bool, nCols),
		bytes:   make([]bytesCol, nCols),
		nulls:   make([][]uint64, nCols),
	}
	words := (maxRows + 63) >> 6
	for c, cs := range schema {
		switch cs.Kind {
		case ColInt64:
			b.ints[c] = make([]int64, 0, maxRows)
		case ColFloat64:
			b.floats[c] = make([]float64, 0, maxRows)
		case ColBool:
			b.bools[c] = make([]bool, 0, maxRows)
		case ColBytes:
			b.bytes[c].init(maxRows)
		}
		if cs.Nullable {
			b.nulls[c] = make([]uint64, words)
		}
	}
	if pkCol >= 0 {
		capSlots := nextPow2(maxRows * 2)
		b.pkCtrl = make([]uint8, capSlots)
		b.pkKeys = make([]int64, capSlots)
		b.pkSlot = make([]uint16, capSlots)
		for i := range b.pkCtrl {
			b.pkCtrl[i] = pkCtrlEmpty
			b.pkSlot[i] = noPKSlot
		}
		b.pkMask = uint64(capSlots - 1)
	}
	b.resetZones()
	return b, nil
}

func (b *Block) resetZones() {
	for c := range len(b.schema) {
		b.zones[c] = ZoneMap{AllNull: true}
	}
}

// Reset clears b back to empty hot mutable mode, retaining backing capacities
// for zero-allocation reuse across flush cycles.
func (b *Block) Reset() {
	b.rows = 0
	b.sealed = false
	b.sealedRaw = b.sealedRaw[:0]
	b.uctSlice = nil
	b.gen = 0
	b.hasPKFilter = false
	b.hasPostings = false
	for c, cs := range b.schema {
		switch cs.Kind {
		case ColInt64:
			b.ints[c] = b.ints[c][:0]
		case ColFloat64:
			b.floats[c] = b.floats[c][:0]
		case ColBool:
			b.bools[c] = b.bools[c][:0]
		case ColBytes:
			b.bytes[c].init(b.maxRows)
		}
		if len(b.nulls[c]) > 0 {
			clear(b.nulls[c])
		}
	}
	if b.pkCol >= 0 {
		for i := range b.pkCtrl {
			b.pkCtrl[i] = pkCtrlEmpty
			b.pkSlot[i] = noPKSlot
		}
	}
	b.resetZones()
}

// RowCount returns the number of rows currently stored.
func (b *Block) RowCount() int { return b.rows }

// ColCount returns the number of columns in the block schema.
func (b *Block) ColCount() int { return len(b.schema) }

// MaxRowsCap returns the configured hot row capacity.
func (b *Block) MaxRowsCap() int { return b.maxRows }

// PKCol returns the primary key column index, or -1 if none.
func (b *Block) PKCol() int { return b.pkCol }

// IsSealed reports whether b is in immutable compressed sealed mode.
func (b *Block) IsSealed() bool { return b.sealed }

// Schema returns the column schema slice (read-only).
func (b *Block) Schema() []ColSchema { return b.schema }

// ZoneMap returns the exact min/max zone map for column col.
func (b *Block) ZoneMap(col int) ZoneMap { return b.zones[col] }

// Int64Col returns the direct typed int64 micro-stripe in hot mode (for exprjit).
func (b *Block) Int64Col(col int) []int64 { return b.ints[col] }

// Float64Col returns the direct typed float64 micro-stripe in hot mode.
func (b *Block) Float64Col(col int) []float64 { return b.floats[col] }

// BoolCol returns the direct typed bool micro-stripe in hot mode.
func (b *Block) BoolCol(col int) []bool { return b.bools[col] }

// NullsCol returns the LSB-first 64-bit word null mask (1 = NULL) in hot mode.
func (b *Block) NullsCol(col int) []uint64 { return b.nulls[col] }

// ReserveRow appends one empty (default-zero / non-null) row slot across all
// columns and returns its uint16 row index.
func (b *Block) ReserveRow() (int, error) {
	if b.sealed {
		return -1, ErrBlockSealed
	}
	if b.rows >= b.maxRows {
		return -1, ErrBlockFull
	}
	row := b.rows
	for c, cs := range b.schema {
		switch cs.Kind {
		case ColInt64:
			b.ints[c] = append(b.ints[c], 0)
		case ColFloat64:
			b.floats[c] = append(b.floats[c], 0)
		case ColBool:
			b.bools[c] = append(b.bools[c], false)
		case ColBytes:
			b.bytes[c].codes = append(b.bytes[c].codes, 0)
		}
	}
	b.rows++
	return row, nil
}

func updateZoneI64(zm *ZoneMap, val int64) {
	zm.AllNull = false
	if !zm.Valid {
		zm.MinI64, zm.MaxI64, zm.Valid = val, val, true
		return
	}
	zm.MinI64 = min(zm.MinI64, val)
	zm.MaxI64 = max(zm.MaxI64, val)
}

func updateZoneF64(zm *ZoneMap, val float64) {
	zm.AllNull = false
	if math.IsNaN(val) {
		return
	}
	if !zm.Valid {
		zm.MinF64, zm.MaxF64, zm.Valid = val, val, true
		return
	}
	zm.MinF64 = min(zm.MinF64, val)
	zm.MaxF64 = max(zm.MaxF64, val)
}

func (b *Block) clearNullHot(col, row int) {
	if len(b.nulls[col]) > 0 {
		b.nulls[col][row>>6] &^= uint64(1) << uint(row&63)
	}
}

func (b *Block) checkHotWrite(col, row int, kind ColKind) error {
	if b.sealed {
		return ErrBlockSealed
	}
	if col < 0 || col >= len(b.schema) || b.schema[col].Kind != kind || row < 0 || row >= b.rows {
		return ErrOutOfRange
	}
	return nil
}

// SetInt64 sets row's int64 value in column col, updating the PK index and zone map.
func (b *Block) SetInt64(col, row int, val int64) error {
	if err := b.checkHotWrite(col, row, ColInt64); err != nil {
		return err
	}
	if col == b.pkCol {
		oldKey := b.ints[col][row]
		wasNull := b.isNullHot(col, row)
		if err := b.insertPK(val, uint16(row)); err != nil {
			return err
		}
		if !wasNull && oldKey != val {
			b.deletePK(oldKey, uint16(row))
		}
	}
	b.ints[col][row] = val
	b.clearNullHot(col, row)
	updateZoneI64(&b.zones[col], val)
	return nil
}

// SetFloat64 sets row's float64 value in column col, updating the zone map.
func (b *Block) SetFloat64(col, row int, val float64) error {
	if err := b.checkHotWrite(col, row, ColFloat64); err != nil {
		return err
	}
	b.floats[col][row] = val
	b.clearNullHot(col, row)
	updateZoneF64(&b.zones[col], val)
	return nil
}

// SetBool sets row's boolean value in column col.
func (b *Block) SetBool(col, row int, val bool) error {
	if err := b.checkHotWrite(col, row, ColBool); err != nil {
		return err
	}
	b.bools[col][row] = val
	b.clearNullHot(col, row)
	iv := int64(0)
	if val {
		iv = 1
	}
	updateZoneI64(&b.zones[col], iv)
	return nil
}

// SetBytes interns val into column col's dictionary arena and stores its code at row.
func (b *Block) SetBytes(col, row int, val []byte) error {
	if err := b.checkHotWrite(col, row, ColBytes); err != nil {
		return err
	}
	b.bytes[col].codes[row] = b.bytes[col].intern(val)
	b.clearNullHot(col, row)
	b.zones[col].AllNull = false
	return nil
}

// SetNull marks (col, row) as SQL NULL.
func (b *Block) SetNull(col, row int) error {
	if b.sealed {
		return ErrBlockSealed
	}
	if col < 0 || col >= len(b.schema) || !b.schema[col].Nullable || row < 0 || row >= b.rows {
		return ErrOutOfRange
	}
	if col == b.pkCol && !b.isNullHot(col, row) {
		b.deletePK(b.ints[col][row], uint16(row))
	}
	b.nulls[col][row>>6] |= uint64(1) << uint(row&63)
	b.zones[col].HasNull = true
	return nil
}

func (b *Block) isNullHot(col, row int) bool {
	if len(b.nulls[col]) == 0 {
		return false
	}
	return b.nulls[col][row>>6]&(uint64(1)<<uint(row&63)) != 0
}

func (b *Block) insertPK(key int64, row uint16) error {
	h := pkMix(key)
	h2 := uint8(h >> 57) // 0..127 (bit 7 == 0)
	pos := h & b.pkMask
	for {
		ctrl := b.pkCtrl[pos]
		if ctrl == pkCtrlEmpty {
			b.pkCtrl[pos] = h2
			b.pkKeys[pos] = key
			b.pkSlot[pos] = row
			return nil
		}
		if ctrl == h2 && b.pkKeys[pos] == key {
			if b.pkSlot[pos] == row {
				return nil
			}
			return ErrDuplicatePK
		}
		pos = (pos + 1) & b.pkMask
	}
}

func (b *Block) deletePK(key int64, row uint16) {
	h := pkMix(key)
	h2 := uint8(h >> 57)
	mask := b.pkMask
	pos := h & mask
	for {
		ctrl := b.pkCtrl[pos]
		if ctrl == pkCtrlEmpty {
			return
		}
		if ctrl == h2 && b.pkKeys[pos] == key && b.pkSlot[pos] == row {
			break
		}
		pos = (pos + 1) & mask
	}
	// Backward-shift deletion preserves tombstone-free linear probing.
	hole := pos
	for {
		pos = (pos + 1) & mask
		ctrl := b.pkCtrl[pos]
		if ctrl == pkCtrlEmpty {
			b.pkCtrl[hole] = pkCtrlEmpty
			b.pkSlot[hole] = noPKSlot
			return
		}
		ideal := pkMix(b.pkKeys[pos]) & mask
		if ((pos - ideal) & mask) >= ((pos - hole) & mask) {
			b.pkCtrl[hole] = ctrl
			b.pkKeys[hole] = b.pkKeys[pos]
			b.pkSlot[hole] = b.pkSlot[pos]
			hole = pos
		}
	}
}

func (b *Block) lookupPKHot(key int64) (int, bool) {
	if b.pkCol < 0 || b.rows == 0 {
		return -1, false
	}
	h := pkMix(key)
	h2 := uint8(h >> 57)
	pos := h & b.pkMask
	// Open-addressed H2-tagged linear probe loop inside L1 cache.
	for {
		ctrl := b.pkCtrl[pos]
		if ctrl == pkCtrlEmpty {
			return -1, false
		}
		if ctrl == h2 && b.pkKeys[pos] == key {
			return int(b.pkSlot[pos]), true
		}
		pos = (pos + 1) & b.pkMask
	}
}

// HotRawBytes returns the approximate uncompressed byte footprint of hot columns.
func (b *Block) HotRawBytes() int {
	total := 0
	for c, cs := range b.schema {
		switch cs.Kind {
		case ColInt64, ColFloat64:
			total += b.rows * 8
		case ColBool:
			total += b.rows
		case ColBytes:
			bc := &b.bytes[c]
			for r := range b.rows {
				if !b.isNullHot(c, r) {
					total += len(bc.bytesAt(bc.codes[r]))
				}
			}
		}
	}
	return total
}

func encodeNullBytes(dst []byte, words []uint64, rows int) []byte {
	nBytes := (rows + 7) >> 3
	if cap(dst) < nBytes {
		dst = make([]byte, nBytes)
	} else {
		dst = dst[:nBytes]
		clear(dst)
	}
	for i := range nBytes {
		w := words[i>>3]
		dst[i] = byte(w >> uint((i&7)*8))
	}
	return dst
}
