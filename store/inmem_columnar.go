package store

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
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

// --- Pointer-free SwissTable PK Index (16-slot SWAR control groups) ----------

const (
	inMemSwissGroupSize = 16
	inMemSwissEmpty     = 0x80
	inMemSwissTombstone = 0xFE
)

type inMemSwissGroup struct {
	ctrl [inMemSwissGroupSize]byte
}

// inMemSwissIndex is a 100% pointer-free (noscan) open-addressed hash table
// mapping int64 primary keys to dense uint32 rowIDs using 16-slot control-byte
// groups and portable SWAR parallel tag matching. Slots store only the 4-byte
// rowID (4x smaller than storing duplicate 64-bit keys); exact key verification
// reads directly from the FOR-delta PK stripe on H2 match.
type inMemSwissIndex struct {
	groups    []inMemSwissGroup
	slots     []uint32 // dense 4-byte rowIDs (0 GC pointers!)
	groupMask uint64
	count     int
}

func inMemHashInt64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func newInMemSwissIndex(n int) inMemSwissIndex {
	if n <= 0 {
		return inMemSwissIndex{}
	}
	// Target <= 0.70 load factor, power-of-two number of 16-slot groups.
	wantSlots := (n*10 + 6) / 7
	if wantSlots < inMemSwissGroupSize {
		wantSlots = inMemSwissGroupSize
	}
	numGroups := uint64(1)
	for int(numGroups)*inMemSwissGroupSize < wantSlots {
		numGroups <<= 1
	}
	groups := make([]inMemSwissGroup, numGroups)
	for i := range groups {
		groups[i] = inMemSwissGroup{
			ctrl: [inMemSwissGroupSize]byte{
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
			},
		}
	}
	return inMemSwissIndex{
		groups:    groups,
		slots:     make([]uint32, numGroups*inMemSwissGroupSize),
		groupMask: numGroups - 1,
	}
}

// matchSWAR8 returns a byte mask where bit (i*8+7) is set iff byte i of w == tag.
func matchSWAR8(w uint64, tag byte) uint64 {
	const lo = 0x0101010101010101
	const hi = 0x8080808080808080
	v := w ^ (lo * uint64(tag))
	return (v - lo) &^ v & hi
}

func (idx *inMemSwissIndex) insert(key int64, rowID uint32, pkKeys []int64) bool {
	if len(idx.groups) == 0 {
		return false
	}
	h := inMemHashInt64(key)
	h2 := byte(h & 0x7F)
	g := (h >> 7) & idx.groupMask
	firstTomb := -1
	for {
		ctrl := &idx.groups[g].ctrl
		base := int(g) * inMemSwissGroupSize
		lo := binary.LittleEndian.Uint64(ctrl[0:8])
		hi := binary.LittleEndian.Uint64(ctrl[8:16])

		// Check duplicates matching h2.
		for m := matchSWAR8(lo, h2); m != 0; m &= m - 1 {
			pos := base + (bits.TrailingZeros64(m) >> 3)
			if pkKeys[idx.slots[pos]] == key {
				return false
			}
		}
		for m := matchSWAR8(hi, h2); m != 0; m &= m - 1 {
			pos := base + 8 + (bits.TrailingZeros64(m) >> 3)
			if pkKeys[idx.slots[pos]] == key {
				return false
			}
		}
		if firstTomb < 0 {
			if m := matchSWAR8(lo, inMemSwissTombstone); m != 0 {
				firstTomb = base + (bits.TrailingZeros64(m) >> 3)
			} else if m := matchSWAR8(hi, inMemSwissTombstone); m != 0 {
				firstTomb = base + 8 + (bits.TrailingZeros64(m) >> 3)
			}
		}
		if m := matchSWAR8(lo, inMemSwissEmpty); m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			pos := base + lane
			if firstTomb >= 0 {
				pos = firstTomb
				idx.groups[pos>>4].ctrl[pos&15] = h2
			} else {
				ctrl[lane] = h2
			}
			idx.slots[pos] = rowID
			idx.count++
			return true
		}
		if m := matchSWAR8(hi, inMemSwissEmpty); m != 0 {
			lane := 8 + (bits.TrailingZeros64(m) >> 3)
			pos := base + lane
			if firstTomb >= 0 {
				pos = firstTomb
				idx.groups[pos>>4].ctrl[pos&15] = h2
			} else {
				ctrl[lane] = h2
			}
			idx.slots[pos] = rowID
			idx.count++
			return true
		}
		g = (g + 1) & idx.groupMask
	}
}

func (idx *inMemSwissIndex) lookup(key int64, snap *InMemSnapshot, pkSlot int) (uint32, bool) {
	if len(idx.groups) == 0 {
		return 0, false
	}
	h := inMemHashInt64(key)
	h2 := byte(h & 0x7F)
	g := (h >> 7) & idx.groupMask
	for {
		ctrl := &idx.groups[g].ctrl
		base := int(g) * inMemSwissGroupSize
		lo := binary.LittleEndian.Uint64(ctrl[0:8])
		for m := matchSWAR8(lo, h2); m != 0; m &= m - 1 {
			rowID := idx.slots[base+(bits.TrailingZeros64(m)>>3)]
			if v, ok := snap.stripes[rowID>>inMemStripeShift].ints[pkSlot].get(int(rowID & inMemStripeMask)); ok && v == key {
				return rowID, true
			}
		}
		hi := binary.LittleEndian.Uint64(ctrl[8:16])
		for m := matchSWAR8(hi, h2); m != 0; m &= m - 1 {
			rowID := idx.slots[base+8+(bits.TrailingZeros64(m)>>3)]
			if v, ok := snap.stripes[rowID>>inMemStripeShift].ints[pkSlot].get(int(rowID & inMemStripeMask)); ok && v == key {
				return rowID, true
			}
		}
		// Any empty slot terminates the probe sequence.
		if matchSWAR8(lo, inMemSwissEmpty)|matchSWAR8(hi, inMemSwissEmpty) != 0 {
			return 0, false
		}
		g = (g + 1) & idx.groupMask
	}
}

func (idx *inMemSwissIndex) cloneWithTombstone(key int64, snap *InMemSnapshot, pkSlot int) (inMemSwissIndex, uint32, bool) {
	if len(idx.groups) == 0 {
		return *idx, 0, false
	}
	h := inMemHashInt64(key)
	h2 := byte(h & 0x7F)
	g := (h >> 7) & idx.groupMask
	for {
		ctrl := &idx.groups[g].ctrl
		base := int(g) * inMemSwissGroupSize
		for lane := range inMemSwissGroupSize {
			c := ctrl[lane]
			if c == h2 {
				rowID := idx.slots[base+lane]
				if v, ok := snap.stripes[rowID>>inMemStripeShift].ints[pkSlot].get(int(rowID & inMemStripeMask)); ok && v == key {
					newGroups := make([]inMemSwissGroup, len(idx.groups))
					copy(newGroups, idx.groups)
					newGroups[g].ctrl[lane] = inMemSwissTombstone
					return inMemSwissIndex{
						groups:    newGroups,
						slots:     idx.slots,
						groupMask: idx.groupMask,
						count:     idx.count - 1,
					}, rowID, true
				}
			}
			if c == inMemSwissEmpty {
				return *idx, 0, false
			}
		}
		g = (g + 1) & idx.groupMask
	}
}

// --- Pointer-free Columnar Micro-Stripes (1024 rows each) --------------------

type inMemIntStripe struct {
	base         int64
	minVal       int64
	maxVal       int64
	sumVal       int64
	nonNullCount uint16
	bitWidth     uint8 // 0..64
	allValid     bool
	// Bit-packed FOR-delta words (empty when bitWidth == 0).
	// For fast branchless unpack, bitWidth == 8/16/32/64 use aligned word reads.
	packed   []uint64
	vals8    []uint8
	vals16   []uint16
	vals32   []uint32
	vals64   []uint64
	validity [inMemBitWords]uint64
}

func (st *inMemIntStripe) valid(row int) bool {
	if st.allValid {
		return true
	}
	return st.validity[row>>6]&(uint64(1)<<uint(row&63)) != 0
}

func (st *inMemIntStripe) get(row int) (int64, bool) {
	if !st.allValid && st.validity[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
		return 0, false
	}
	switch st.bitWidth {
	case 0:
		return st.base, true
	case 8:
		return st.base + int64(st.vals8[row]), true
	case 16:
		return st.base + int64(st.vals16[row]), true
	case 32:
		return st.base + int64(st.vals32[row]), true
	case 64:
		return st.base + int64(st.vals64[row]), true
	default:
		w := uint64(st.bitWidth)
		bitPos := uint64(row) * w
		wordIdx := bitPos >> 6
		bitOff := bitPos & 63
		mask := (uint64(1) << w) - 1
		v := st.packed[wordIdx] >> bitOff
		if bitOff+w > 64 {
			v |= st.packed[wordIdx+1] << (64 - bitOff)
		}
		return st.base + int64(v&mask), true
	}
}

func (st *inMemIntStripe) byteSize() int {
	n := len(st.packed)*8 + len(st.vals8) + len(st.vals16)*2 + len(st.vals32)*4 + len(st.vals64)*8
	if !st.allValid {
		n += inMemBitWords * 8
	}
	return n
}

type inMemFloatStripe struct {
	vals         []float64
	minVal       float64
	maxVal       float64
	sumVal       float64
	nonNullCount uint16
	allValid     bool
	validity     [inMemBitWords]uint64
}

type inMemBoolStripe struct {
	bits         [inMemBitWords]uint64
	validity     [inMemBitWords]uint64
	nonNullCount uint16
	trueCount    uint16
	allValid     bool
}

type inMemDictStripe struct {
	codes8       []uint8  // used when dictCount <= 256 (1 B/row!)
	codes        []uint16 // used when dictCount > 256
	dictOff      []uint32 // len == dictCount+1
	dictBytes    []byte   // contiguous pointer-free UTF-8 dictionary arena
	nonNullCount uint16
	allValid     bool
	validity     [inMemBitWords]uint64
}

func (st *inMemDictStripe) getBytes(row int) ([]byte, bool) {
	if !st.allValid && st.validity[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
		return nil, false
	}
	var code uint16
	if st.codes8 != nil {
		code = uint16(st.codes8[row])
	} else {
		code = st.codes[row]
	}
	return st.dictBytes[st.dictOff[code]:st.dictOff[code+1]], true
}

func (st *inMemDictStripe) byteSize() int {
	n := len(st.codes8) + len(st.codes)*2 + len(st.dictOff)*4 + len(st.dictBytes)
	if !st.allValid {
		n += inMemBitWords * 8
	}
	return n
}

type inMemStripe struct {
	rows   uint16
	allLiv bool
	live   [inMemBitWords]uint64
	ints   []inMemIntStripe
	floats []inMemFloatStripe
	bools  []inMemBoolStripe
	dicts  []inMemDictStripe
}

func (s *inMemStripe) isLive(row int) bool {
	if s.allLiv {
		return true
	}
	return s.live[row>>6]&(uint64(1)<<uint(row&63)) != 0
}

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
	rowID, ok := snap.pkIndex.lookup(pk, snap, pkSlot)
	if !ok {
		return 0, false
	}
	st := &snap.stripes[rowID>>inMemStripeShift]
	if !st.isLive(int(rowID & inMemStripeMask)) {
		return 0, false
	}
	return rowID, true
}

// GetInt64 decodes one int64 cell directly from its bit-packed FOR-delta stripe.
func (snap *InMemSnapshot) GetInt64(col int, rowID uint32) (int64, bool) {
	if snap == nil || col < 0 || col >= len(snap.colSlot) || snap.schema.Cols[col].Kind != InMemColInt64 || uint64(rowID) >= snap.totalRows {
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
	if snap == nil || col < 0 || col >= len(snap.colSlot) || snap.schema.Cols[col].Kind != InMemColDictString || uint64(rowID) >= snap.totalRows {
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
	word := uint64(1) << uint(r&63)
	switch snap.schema.Cols[col].Kind {
	case InMemColInt64:
		ic := &st.ints[slot]
		return !ic.allValid && ic.validity[r>>6]&word == 0
	case InMemColFloat64:
		fc := &st.floats[slot]
		return !fc.allValid && fc.validity[r>>6]&word == 0
	case InMemColBool:
		bc := &st.bools[slot]
		return !bc.allValid && bc.validity[r>>6]&word == 0
	case InMemColDictString:
		dc := &st.dicts[slot]
		return !dc.allValid && dc.validity[r>>6]&word == 0
	default:
		return true
	}
}

// Int64 reads one live, non-NULL int64 cell from snap.
func (snap *InMemSnapshot) Int64(col, row int) (int64, bool) {
	if snap == nil || col < 0 || col >= len(snap.colSlot) || row < 0 || uint64(row) >= snap.totalRows {
		return 0, false
	}
	if snap.schema.Cols[col].Kind != InMemColInt64 {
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
	if snap == nil || col < 0 || col >= len(snap.colSlot) || row < 0 || uint64(row) >= snap.totalRows {
		return 0, false
	}
	if snap.schema.Cols[col].Kind != InMemColFloat64 {
		return 0, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return 0, false
	}
	fc := &st.floats[snap.colSlot[col]]
	if !fc.allValid && fc.validity[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
		return 0, false
	}
	return fc.vals[r], true
}

// Bool reads one live, non-NULL bool cell from snap.
func (snap *InMemSnapshot) Bool(col, row int) (bool, bool) {
	if snap == nil || col < 0 || col >= len(snap.colSlot) || row < 0 || uint64(row) >= snap.totalRows {
		return false, false
	}
	if snap.schema.Cols[col].Kind != InMemColBool {
		return false, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return false, false
	}
	bc := &st.bools[snap.colSlot[col]]
	word := uint64(1) << uint(r&63)
	if !bc.allValid && bc.validity[r>>6]&word == 0 {
		return false, false
	}
	return bc.bits[r>>6]&word != 0, true
}

// DictBytes returns a zero-copy byte slice for one live, non-NULL dictionary
// text cell from snap.
func (snap *InMemSnapshot) DictBytes(col, row int) ([]byte, bool) {
	if snap == nil || col < 0 || col >= len(snap.colSlot) || row < 0 || uint64(row) >= snap.totalRows {
		return nil, false
	}
	if snap.schema.Cols[col].Kind != InMemColDictString {
		return nil, false
	}
	st := &snap.stripes[uint64(row)>>inMemStripeShift]
	r := row & inMemStripeMask
	if !st.isLive(r) {
		return nil, false
	}
	return st.dicts[snap.colSlot[col]].getBytes(r)
}

// RangeScanInt64 appends all live rowIDs whose col value falls in [lo, hi]
// using per-stripe zone-map pruning. Runs with 0 B/0 allocs when dst has cap.
func (snap *InMemSnapshot) RangeScanInt64(col int, lo, hi int64, dst []uint32) []uint32 {
	if snap == nil || lo > hi || col < 0 || col >= len(snap.colSlot) {
		return dst
	}
	slot := snap.colSlot[col]
	for si := range snap.stripes {
		st := &snap.stripes[si]
		ic := &st.ints[slot]
		if ic.nonNullCount == 0 || ic.maxVal < lo || ic.minVal > hi {
			continue
		}
		baseID := uint32(si << inMemStripeShift)
		n := int(st.rows)
		if st.allLiv && ic.allValid && ic.minVal >= lo && ic.maxVal <= hi {
			for r := range n {
				dst = append(dst, baseID+uint32(r))
			}
			continue
		}
		for r := range n {
			if !st.isLive(r) {
				continue
			}
			v, ok := ic.get(r)
			if ok && v >= lo && v <= hi {
				dst = append(dst, baseID+uint32(r))
			}
		}
	}
	return dst
}

// FilterSumInt64 computes COUNT and SUM(sumCol) for all live rows where
// filterCol is in [lo, hi], combining zone-map stripe skipping/bulk-accept with
// tight unrolled typed loops (>1B rows/s/core, 0 B/0 allocs).
func (snap *InMemSnapshot) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count int64, sum int64) {
	if snap == nil || lo > hi {
		return 0, 0
	}
	if filterCol < 0 || filterCol >= len(snap.colSlot) || snap.schema.Cols[filterCol].Kind != InMemColInt64 {
		return 0, 0
	}
	if sumCol < 0 || sumCol >= len(snap.colSlot) || snap.schema.Cols[sumCol].Kind != InMemColInt64 {
		return 0, 0
	}
	fSlot := snap.colSlot[filterCol]
	sSlot := snap.colSlot[sumCol]
	for si := range snap.stripes {
		st := &snap.stripes[si]
		fc := &st.ints[fSlot]
		sc := &st.ints[sSlot]
		if fc.nonNullCount == 0 || fc.maxVal < lo || fc.minVal > hi {
			continue
		}
		if st.allLiv && fc.allValid && sc.allValid && fc.minVal >= lo && fc.maxVal <= hi {
			count += int64(st.rows)
			sum += sc.sumVal
			continue
		}
		n := int(st.rows)
		// Fast aligned path for 100% live & valid stripes (no per-row bitmap checks).
		if st.allLiv && fc.allValid && sc.allValid {
			count, sum = filterSumAlignedInt64(fc, sc, n, lo, hi, count, sum)
			continue
		}
		for r := range n {
			if !st.isLive(r) {
				continue
			}
			fv, ok := fc.get(r)
			if !ok || fv < lo || fv > hi {
				continue
			}
			sv, ok2 := sc.get(r)
			if ok2 {
				count++
				sum += sv
			}
		}
	}
	return count, sum
}

func filterSumAlignedInt64(fc, sc *inMemIntStripe, n int, lo, hi, count, sum int64) (int64, int64) {
	if n <= 0 {
		return count, sum
	}
	fBase := fc.base
	sBase := sc.base
	var loRel uint64
	if lo > fBase {
		loRel = uint64(lo) - uint64(fBase)
	}
	var hiRel uint64
	if hi < fc.maxVal {
		hiRel = uint64(hi) - uint64(fBase)
	} else {
		hiRel = uint64(fc.maxVal) - uint64(fBase)
	}
	// Fast branchless unsigned-range path: (v - loU) <= spanU cuts 2 compares to 1.
	if fc.bitWidth == 8 {
		if loRel > 255 || loRel > hiRel {
			return count, sum
		}
		if hiRel > 255 {
			hiRel = 255
		}
		loU := uint8(loRel)
		spanU := uint8(hiRel - loRel)
		fv := fc.vals8[:n]
		_ = fv[n-1]
		if sc.bitWidth == 16 {
			sv := sc.vals16[:n]
			_ = sv[n-1]
			var c0, c1, s0, s1 int64
			i := 0
			for ; i+3 < n; i += 4 {
				f0, f1, f2, f3 := fv[i], fv[i+1], fv[i+2], fv[i+3]
				v0, v1, v2, v3 := int64(sv[i]), int64(sv[i+1]), int64(sv[i+2]), int64(sv[i+3])
				var m0, m1, m2, m3 int64
				if f0-loU <= spanU {
					m0 = 1
				}
				if f1-loU <= spanU {
					m1 = 1
				}
				if f2-loU <= spanU {
					m2 = 1
				}
				if f3-loU <= spanU {
					m3 = 1
				}
				c0 += m0 + m2
				c1 += m1 + m3
				s0 += (v0 & -m0) + (v2 & -m2)
				s1 += (v1 & -m1) + (v3 & -m3)
			}
			for ; i < n; i++ {
				if fv[i]-loU <= spanU {
					c0++
					s0 += int64(sv[i])
				}
			}
			c := c0 + c1
			return count + c, sum + s0 + s1 + c*sBase
		}
		if sc.bitWidth == 8 {
			sv := sc.vals8[:n]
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
			return count + c, sum + dsum + c*sBase
		}
		if sc.bitWidth == 32 {
			sv := sc.vals32[:n]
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
			return count + c, sum + dsum + c*sBase
		}
	}
	if fc.bitWidth == 16 && sc.bitWidth == 16 {
		if loRel > 65535 || loRel > hiRel {
			return count, sum
		}
		if hiRel > 65535 {
			hiRel = 65535
		}
		loU := uint16(loRel)
		spanU := uint16(hiRel - loRel)
		fv := fc.vals16[:n]
		sv := sc.vals16[:n]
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
		return count + c, sum + dsum + c*sBase
	}
	if fc.bitWidth == 32 && sc.bitWidth == 32 {
		if loRel > math.MaxUint32 || loRel > hiRel {
			return count, sum
		}
		if hiRel > math.MaxUint32 {
			hiRel = math.MaxUint32
		}
		loU := uint32(loRel)
		spanU := uint32(hiRel - loRel)
		fv := fc.vals32[:n]
		sv := sc.vals32[:n]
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
		return count + c, sum + dsum + c*sBase
	}
	for r := range n {
		fv, _ := fc.get(r)
		if fv >= lo && fv <= hi {
			sv, _ := sc.get(r)
			count++
			sum += sv
		}
	}
	return count, sum
}

// GroupByDictSumInt64 accumulates per-dictionary-code COUNT and SUM(sumCol)
// into caller-owned dstCounts/dstSums (indexed by code within single-dict
// schemas; returns false if any stripe dictionary exceeds len(dstCounts)).
// Executes with 0 B/0 allocs warm.
func (snap *InMemSnapshot) GroupByDictSumInt64(dictCol, sumCol int, dstCounts, dstSums []int64) bool {
	if snap == nil || len(dstCounts) == 0 || len(dstCounts) != len(dstSums) {
		return false
	}
	if dictCol < 0 || dictCol >= len(snap.colSlot) || snap.schema.Cols[dictCol].Kind != InMemColDictString {
		return false
	}
	if sumCol < 0 || sumCol >= len(snap.colSlot) || snap.schema.Cols[sumCol].Kind != InMemColInt64 {
		return false
	}
	dSlot := snap.colSlot[dictCol]
	sSlot := snap.colSlot[sumCol]
	clear(dstCounts)
	clear(dstSums)
	for si := range snap.stripes {
		st := &snap.stripes[si]
		dc := &st.dicts[dSlot]
		sc := &st.ints[sSlot]
		if len(dc.dictOff)-1 > len(dstCounts) {
			return false
		}
		n := int(st.rows)
		if st.allLiv && dc.allValid && sc.allValid && sc.bitWidth == 16 && dc.codes8 != nil {
			codes := dc.codes8[:n]
			vals := sc.vals16[:n]
			base := sc.base
			for r := range n {
				c := codes[r]
				dstCounts[c]++
				dstSums[c] += base + int64(vals[r])
			}
			continue
		}
		if st.allLiv && dc.allValid && sc.allValid && sc.bitWidth == 16 {
			codes := dc.codes[:n]
			vals := sc.vals16[:n]
			base := sc.base
			for r := range n {
				c := codes[r]
				dstCounts[c]++
				dstSums[c] += base + int64(vals[r])
			}
			continue
		}
		for r := range n {
			if !st.isLive(r) {
				continue
			}
			if !dc.allValid && dc.validity[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
				continue
			}
			sv, ok := sc.get(r)
			if !ok {
				continue
			}
			var c uint16
			if dc.codes8 != nil {
				c = uint16(dc.codes8[r])
			} else {
				c = dc.codes[r]
			}
			dstCounts[c]++
			dstSums[c] += sv
		}
	}
	return true
}

// --- Wait-free RCU Table Wrapper & Builder -----------------------------------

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
	newIdx, rowID, ok := cur.pkIndex.cloneWithTombstone(pk, cur, pkSlot)
	if !ok {
		return false
	}
	si := int(rowID >> inMemStripeShift)
	row := int(rowID & inMemStripeMask)
	newStripes := make([]inMemStripe, len(cur.stripes))
	copy(newStripes, cur.stripes)
	st := newStripes[si]
	if st.allLiv {
		for w := range inMemBitWords {
			st.live[w] = ^uint64(0)
		}
		st.allLiv = false
	}
	st.live[row>>6] &^= uint64(1) << uint(row&63)
	newStripes[si] = st
	next := *cur
	next.stripes = newStripes
	next.pkIndex = newIdx
	next.liveRows = cur.liveRows - 1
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
		st.floats[i] = encodeInMemFloatStripe(b.curFloats[i][:n], b.curFloatV[i], n)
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

func encodeInMemIntStripe(vals []int64, valid [inMemBitWords]uint64, n int) inMemIntStripe {
	var (
		minV, maxV int64
		sumV       int64
		nonNull    int
	)
	for r := range n {
		if valid[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
			continue
		}
		v := vals[r]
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
		sumV += v
		nonNull++
	}
	st := inMemIntStripe{
		base:         minV,
		minVal:       minV,
		maxVal:       maxV,
		sumVal:       sumV,
		nonNullCount: uint16(nonNull),
		allValid:     nonNull == n,
		validity:     valid,
	}
	if nonNull == 0 {
		return st
	}
	span := uint64(maxV) - uint64(minV)
	var bw uint8
	if span > 0 {
		bw = uint8(bits.Len64(span))
	}
	// Promote irregular widths slightly to aligned 8/16/32/64-bit lanes for
	// branchless >1B rows/s/core vectorized scan throughput when delta is tiny.
	switch {
	case bw == 0:
		st.bitWidth = 0
	case bw <= 8:
		st.bitWidth = 8
		out := make([]uint8, n)
		for r := range n {
			out[r] = uint8(uint64(vals[r]) - uint64(minV))
		}
		st.vals8 = out
	case bw <= 16:
		st.bitWidth = 16
		out := make([]uint16, n)
		for r := range n {
			out[r] = uint16(uint64(vals[r]) - uint64(minV))
		}
		st.vals16 = out
	case bw <= 32:
		st.bitWidth = 32
		out := make([]uint32, n)
		for r := range n {
			out[r] = uint32(uint64(vals[r]) - uint64(minV))
		}
		st.vals32 = out
	default:
		st.bitWidth = 64
		out := make([]uint64, n)
		for r := range n {
			out[r] = uint64(vals[r]) - uint64(minV)
		}
		st.vals64 = out
	}
	return st
}

func encodeInMemFloatStripe(vals []float64, valid [inMemBitWords]uint64, n int) inMemFloatStripe {
	out := make([]float64, n)
	copy(out, vals)
	var (
		minV, maxV, sumV float64
		nonNull          int
	)
	for r := range n {
		if valid[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
			continue
		}
		v := vals[r]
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
		sumV += v
		nonNull++
	}
	return inMemFloatStripe{
		vals:         out,
		minVal:       minV,
		maxVal:       maxV,
		sumVal:       sumV,
		nonNullCount: uint16(nonNull),
		allValid:     nonNull == n,
		validity:     valid,
	}
}

func encodeInMemBoolStripe(bitsArr, valid [inMemBitWords]uint64, n int) inMemBoolStripe {
	var nonNull, trues int
	for r := range n {
		if valid[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
			continue
		}
		nonNull++
		if bitsArr[r>>6]&(uint64(1)<<uint(r&63)) != 0 {
			trues++
		}
	}
	return inMemBoolStripe{
		bits:         bitsArr,
		validity:     valid,
		nonNullCount: uint16(nonNull),
		trueCount:    uint16(trues),
		allValid:     nonNull == n,
	}
}

func encodeInMemDictStripe(arena []byte, offs, lens *[InMemStripeSize]uint32, valid [inMemBitWords]uint64, n int, dictMap *bytemap.Table[uint16]) inMemDictStripe {
	dictMap.Reset()
	dictOff := make([]uint32, 1, 33)
	var dictBytes []byte
	codes := make([]uint16, n)
	nonNull := 0
	for r := range n {
		if valid[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
			continue
		}
		nonNull++
		off := offs[r]
		v := arena[off : off+lens[r]]
		code, ok := dictMap.Get(v)
		if !ok {
			code = uint16(len(dictOff) - 1)
			dictMap.Put(v, code)
			dictBytes = append(dictBytes, v...)
			dictOff = append(dictOff, uint32(len(dictBytes)))
		}
		codes[r] = code
	}
	if len(dictOff)-1 <= 256 {
		c8 := make([]uint8, n)
		for i, c := range codes {
			c8[i] = uint8(c)
		}
		return inMemDictStripe{
			codes8:       c8,
			dictOff:      dictOff,
			dictBytes:    dictBytes,
			nonNullCount: uint16(nonNull),
			allValid:     nonNull == n,
			validity:     valid,
		}
	}
	return inMemDictStripe{
		codes:        codes,
		dictOff:      dictOff,
		dictBytes:    dictBytes,
		nonNullCount: uint16(nonNull),
		allValid:     nonNull == n,
		validity:     valid,
	}
}
