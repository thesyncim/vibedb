package exchange

import (
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
)

const (
	// xcb2Magic identifies an exchange CSB2 block envelope ("XCB2").
	// As a little-endian uint32 it is 0x32424358 (~843 MiB), far above
	// MaxBatchBytes (4 MiB), so it cannot collide with any valid colwire v1 block.
	xcb2Magic       = "XCB2"
	xcb2Version     = 1
	xcb2FlagLZ4     = 1
	xcb2HeaderFixed = 8 // magic(4)+ver(1)+flags(1)+colCount(2)
	xcb2CRCBytes    = 4
	xcb2LZ4MinBytes = 256
	xcb2MinRows     = 2 // handle small batches (2..7 rows) in XCB2; 1-row plain v1 stays smaller & passes TestBlockLimits

	xcbColInt64      uint8 = 0
	xcbColDecimal    uint8 = 1
	xcbColDict       uint8 = 2
	xcbColStructural uint8 = 3
	xcbColBool       uint8 = 4
	xcbColNull       uint8 = 5
	xcbColKindMask   uint8 = 0x7f
	xcbColHasNullBit uint8 = 0x80
)

const maxPooledCSB2Bytes = 1 << 20

var (
	csb2EncPool = memlife.NewPool(nil, (*csb2EncState).resetForPool)
	csb2DecPool = memlife.NewPool(nil, (*csb2DecState).resetForPool)
)

func isXCB2(data []byte) bool {
	return len(data) >= 4 &&
		data[0] == 'X' && data[1] == 'C' && data[2] == 'B' && data[3] == '2'
}

func xcbColType(kind uint8) colwire.StreamColType {
	switch kind {
	case xcbColInt64:
		return colwire.StreamColInt64
	case xcbColDecimal:
		return colwire.StreamColDecimal
	case xcbColDict:
		return colwire.StreamColDict
	default:
		return colwire.StreamColStructural
	}
}

func isCSB2SideOnlyKind(kind uint8) bool {
	base := kind & xcbColKindMask
	return base == xcbColBool || base == xcbColNull
}

func fillCSB2Spec(dst []colwire.StreamColSpec, kinds []uint8) []colwire.StreamColSpec {
	dst = dst[:0]
	for _, k := range kinds {
		base := k & xcbColKindMask
		if base == xcbColBool || base == xcbColNull {
			continue
		}
		s := colwire.StreamColSpec{Type: xcbColType(base)}
		if base == xcbColDict {
			s.MaxDictEntries = colwire.DefaultStreamDictMaxEntries
		}
		dst = append(dst, s)
	}
	return dst
}

// isCSB2Int reports whether cell is a canonical int64 value without a -0 spelling.
func isCSB2Int(c *query.Cell) (int64, bool) {
	v, ok := c.Int64()
	if !ok {
		return 0, false
	}
	if raw := c.Payload(); len(raw) != 0 && raw[0] == '-' && v == 0 {
		return 0, false
	}
	return v, true
}

// isCSB2Decimal reports whether cell is a non-integer finite JSON number with an exact spelling.
func isCSB2Decimal(c *query.Cell) ([]byte, bool) {
	if c.Kind() != query.TypeNumber {
		return nil, false
	}
	if _, isInt := c.Int64(); isInt {
		return nil, false
	}
	raw := c.Payload()
	if len(raw) == 0 {
		return nil, false
	}
	f, ok := c.Float64()
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, false
	}
	return raw, true
}

// isCSB2CleanString reports whether cell is a clean unescaped JSON string and
// returns its unquoted content bytes.
func isCSB2CleanString(c *query.Cell) ([]byte, bool) {
	raw := query.CleanStringSpelling(c)
	if len(raw) < 2 {
		return nil, false
	}
	return raw[1 : len(raw)-1], true
}

// classifyCSB2Cell returns the XCB2 column class for a single cell (using
// xcbColStructural as the generic clean-string class before cardinality choice).
func classifyCSB2Cell(c *query.Cell) (uint8, bool) {
	if c.IsNull() {
		return xcbColNull, true
	}
	if _, ok := c.Bool(); ok {
		return xcbColBool, true
	}
	if _, ok := isCSB2Int(c); ok {
		return xcbColInt64, true
	}
	if _, ok := isCSB2Decimal(c); ok {
		return xcbColDecimal, true
	}
	if _, ok := isCSB2CleanString(c); ok {
		return xcbColStructural, true
	}
	return 0, false
}

// looksStructural reports whether s matches a shape handled by CSB2's CSW1
// structural codecs (UUID, UTC timestamp, or IPv4).
func looksStructural(s []byte) bool {
	n := len(s)
	// UUID: 8-4-4-4-12
	if n == 36 && s[8] == '-' && s[13] == '-' && s[18] == '-' && s[23] == '-' {
		return true
	}
	// UTC timestamp: YYYY-MM-DDTHH:MM:SS...Z
	if n >= 20 && s[4] == '-' && s[7] == '-' && s[10] == 'T' && s[13] == ':' && s[16] == ':' && s[n-1] == 'Z' {
		return true
	}
	// IPv4: 7..15 bytes, digits and 3 dots
	if n >= 7 && n <= 15 {
		dots := 0
		ok := true
		for _, b := range s {
			if b == '.' {
				dots++
			} else if b < '0' || b > '9' {
				ok = false
				break
			}
		}
		if ok && dots == 3 {
			return true
		}
	}
	return false
}

func fnv1a64(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	if h == 0 {
		return 1
	}
	return h
}

type stringKindSampler struct {
	table    [256]uint64
	distinct int
}

func (s *stringKindSampler) add(b []byte) {
	h := fnv1a64(b)
	idx := uint8(h ^ (h >> 8))
	for {
		cur := s.table[idx]
		if cur == 0 {
			s.table[idx] = h
			s.distinct++
			return
		}
		if cur == h {
			return
		}
		idx++
	}
}

// pickStringColKindStaged chooses xcbColDict vs xcbColStructural directly over
// a pointer-free staged column with zero allocations.
func pickStringColKindStaged(st *csb2ColStage) uint8 {
	n := len(st.ends)
	if n == 0 {
		return xcbColStructural
	}
	if st.hasNull {
		var start uint32
		for i := range n {
			end := st.ends[i]
			if !bitmapGet(st.nulls, i) {
				if looksStructural(st.bytes[start:end]) {
					return xcbColStructural
				}
				break
			}
			start = end
		}
	} else if looksStructural(st.bytes[:st.ends[0]]) {
		return xcbColStructural
	}
	sample := min(n, 128)
	var seen stringKindSampler
	var start uint32
	for i := range sample {
		end := st.ends[i]
		if st.hasNull && bitmapGet(st.nulls, i) {
			start = end
			continue
		}
		seen.add(st.bytes[start:end])
		start = end
		if seen.distinct*2 > sample {
			return xcbColStructural
		}
	}
	return xcbColDict
}

func bitmapBytes(n int) int { return (n + 7) >> 3 }

func bitmapGet(b []byte, i int) bool {
	return b[i>>3]&(1<<uint(i&7)) != 0
}

func bitmapSet(b []byte, i int) {
	b[i>>3] |= 1 << uint(i&7)
}

func growZeroBitmap(b []byte, n int) []byte {
	need := bitmapBytes(n)
	if cap(b) < need {
		grown := make([]byte, need, max(cap(b)*2, need))
		copy(grown, b)
		return grown
	}
	if len(b) < need {
		old := len(b)
		b = b[:need]
		clear(b[old:])
	}
	return b
}

// csb2ColStage is a pointer-free (noscan) per-column staging buffer used by
// Producer blocks so staged rows never incur GC pointer scanning.
type csb2ColStage struct {
	kind    uint8
	hasNull bool
	rows    int
	ints    []int64
	bytes   []byte
	ends    []uint32
	nulls   []byte // LSB-first null bitmap (allocated lazily only when hasNull)
	bools   []byte // LSB-first bool bitmap (used when kind == xcbColBool)
}

func (s *csb2ColStage) reset() {
	s.kind = 0
	s.hasNull = false
	s.rows = 0
	s.ints = s.ints[:0]
	s.bytes = s.bytes[:0]
	s.ends = s.ends[:0]
	s.nulls = s.nulls[:0]
	s.bools = s.bools[:0]
}

func truncateBitmap(b []byte, prevRows, needBits int) []byte {
	if len(b) > needBits {
		b = b[:needBits]
	}
	if needBits > 0 && len(b) == needBits && prevRows&7 != 0 {
		b[needBits-1] &= (1 << uint(prevRows&7)) - 1
	}
	return b
}

func (s *csb2ColStage) truncate(prevRows int) {
	s.rows = prevRows
	if len(s.ints) > prevRows {
		s.ints = s.ints[:prevRows]
	}
	if len(s.ends) > prevRows {
		s.ends = s.ends[:prevRows]
		if prevRows == 0 {
			s.bytes = s.bytes[:0]
		} else {
			s.bytes = s.bytes[:s.ends[prevRows-1]]
		}
	}
	needBits := bitmapBytes(prevRows)
	s.nulls = truncateBitmap(s.nulls, prevRows, needBits)
	s.bools = truncateBitmap(s.bools, prevRows, needBits)
	if prevRows == 0 {
		s.hasNull = false
	}
}

func (s *csb2ColStage) setNullBit(row, total int) {
	if !s.hasNull {
		s.hasNull = true
		s.nulls = growZeroBitmap(s.nulls, total)
		clear(s.nulls)
	}
	bitmapSet(s.nulls, row)
}

func (s *csb2ColStage) markNullAt(row int) {
	s.hasNull = true
	s.nulls = growZeroBitmap(s.nulls, row+1)
	bitmapSet(s.nulls, row)
}

// upgradeFromNull promotes an all-NULL staged column of s.rows rows into realKind.
func (s *csb2ColStage) upgradeFromNull(realKind uint8) {
	n := s.rows
	s.kind = realKind
	s.hasNull = true
	s.nulls = growZeroBitmap(s.nulls, n)
	for i := range n {
		bitmapSet(s.nulls, i)
	}
	switch realKind {
	case xcbColInt64:
		s.ints = slices.Grow(s.ints[:0], n)[:n]
		clear(s.ints)
	case xcbColDecimal:
		s.bytes = s.bytes[:0]
		s.ends = slices.Grow(s.ends[:0], n)[:n]
		for i := range n {
			s.bytes = append(s.bytes, '0')
			s.ends[i] = uint32(len(s.bytes))
		}
	case xcbColDict, xcbColStructural:
		s.bytes = s.bytes[:0]
		s.ends = slices.Grow(s.ends[:0], n)[:n]
		clear(s.ends)
	case xcbColBool:
		s.bools = growZeroBitmap(s.bools[:0], n)
		clear(s.bools)
	}
}

func (s *csb2ColStage) appendNullDummy() bool {
	row := s.rows
	s.markNullAt(row)
	switch s.kind {
	case xcbColNull:
		s.rows++
		return true
	case xcbColInt64:
		s.ints = append(s.ints, 0)
		s.rows++
		return true
	case xcbColDecimal:
		if uint64(len(s.bytes))+1 > math.MaxUint32 {
			return false
		}
		s.bytes = append(s.bytes, '0')
		s.ends = append(s.ends, uint32(len(s.bytes)))
		s.rows++
		return true
	case xcbColDict, xcbColStructural:
		// Reuse last non-null value so structural codecs (UUID/TS/IPv4) stay homogeneous.
		if len(s.ends) > 0 {
			var start uint32
			if len(s.ends) > 1 {
				start = s.ends[len(s.ends)-2]
			}
			prev := s.bytes[start:s.ends[len(s.ends)-1]]
			if uint64(len(s.bytes))+uint64(len(prev)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, prev...)
		}
		s.ends = append(s.ends, uint32(len(s.bytes)))
		s.rows++
		return true
	case xcbColBool:
		s.bools = growZeroBitmap(s.bools, row+1)
		s.rows++
		return true
	default:
		return false
	}
}

// appendCells gathers rows at positions from col into s, failing cleanly if any
// cell violates the column's homogeneous XCB2 type.
func (s *csb2ColStage) appendCells(col []query.Cell, positions []int32, setKind bool) bool {
	if len(positions) == 0 {
		return true
	}
	if setKind {
		s.reset()
		s.kind = xcbColNull
	}
	if s.hasNull {
		s.nulls = growZeroBitmap(s.nulls, s.rows+len(positions))
	}
	for _, pos := range positions {
		cell := &col[pos]
		if cell.IsNull() {
			if !s.appendNullDummy() {
				return false
			}
			continue
		}
		if s.kind == xcbColNull {
			k, ok := classifyCSB2Cell(cell)
			if !ok || k == xcbColNull {
				return false
			}
			s.upgradeFromNull(k)
			s.nulls = growZeroBitmap(s.nulls, s.rows+len(positions))
		}
		switch s.kind {
		case xcbColInt64:
			v, ok := isCSB2Int(cell)
			if !ok {
				return false
			}
			s.ints = append(s.ints, v)
		case xcbColDecimal:
			raw, ok := isCSB2Decimal(cell)
			if !ok || uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends = append(s.ends, uint32(len(s.bytes)))
		case xcbColDict, xcbColStructural:
			raw, ok := isCSB2CleanString(cell)
			if !ok || uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends = append(s.ends, uint32(len(s.bytes)))
		case xcbColBool:
			bv, ok := cell.Bool()
			if !ok {
				return false
			}
			s.bools = growZeroBitmap(s.bools, s.rows+1)
			if bv {
				bitmapSet(s.bools, s.rows)
			}
		default:
			return false
		}
		s.rows++
	}
	return true
}

// appendAllCells appends every cell in col into s (used by AppendBlock fast path).
func (s *csb2ColStage) appendAllCells(col []query.Cell) bool {
	if len(col) == 0 {
		return false
	}
	s.reset()
	s.kind = xcbColNull
	// Fast non-null path: scan first non-null row and keep s.nulls untouched if no nulls occur.
	firstNonNull := -1
	for i := range col {
		if !col[i].IsNull() {
			firstNonNull = i
			break
		}
	}
	if firstNonNull < 0 {
		s.rows = len(col)
		return true
	}
	k, ok := classifyCSB2Cell(&col[firstNonNull])
	if !ok || k == xcbColNull {
		return false
	}
	s.kind = k
	if firstNonNull > 0 {
		s.hasNull = true
		s.nulls = growZeroBitmap(s.nulls, len(col))
		clear(s.nulls)
		for i := range firstNonNull {
			bitmapSet(s.nulls, i)
		}
	}
	switch k {
	case xcbColInt64:
		s.ints = slices.Grow(s.ints[:0], len(col))[:len(col)]
		clear(s.ints[:firstNonNull])
		for i := firstNonNull; i < len(col); i++ {
			if col[i].IsNull() {
				s.setNullBit(i, len(col))
				s.ints[i] = 0
				continue
			}
			v, ok := isCSB2Int(&col[i])
			if !ok {
				return false
			}
			s.ints[i] = v
		}
		s.rows = len(col)
		return true
	case xcbColDecimal:
		s.bytes = s.bytes[:0]
		s.ends = slices.Grow(s.ends[:0], len(col))[:len(col)]
		for i := range firstNonNull {
			s.bytes = append(s.bytes, '0')
			s.ends[i] = uint32(len(s.bytes))
		}
		for i := firstNonNull; i < len(col); i++ {
			if col[i].IsNull() {
				s.setNullBit(i, len(col))
				s.bytes = append(s.bytes, '0')
				s.ends[i] = uint32(len(s.bytes))
				continue
			}
			raw, ok := isCSB2Decimal(&col[i])
			if !ok || uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends[i] = uint32(len(s.bytes))
		}
		s.rows = len(col)
		return true
	case xcbColStructural:
		s.bytes = s.bytes[:0]
		s.ends = slices.Grow(s.ends[:0], len(col))[:len(col)]
		firstRaw, ok := isCSB2CleanString(&col[firstNonNull])
		if !ok || uint64(firstNonNull+1)*uint64(len(firstRaw)) > math.MaxUint32 {
			return false
		}
		for i := range firstNonNull {
			s.bytes = append(s.bytes, firstRaw...)
			s.ends[i] = uint32(len(s.bytes))
		}
		var lastStart uint32
		lastEnd := uint32(len(s.bytes))
		for i := firstNonNull; i < len(col); i++ {
			if col[i].IsNull() {
				s.setNullBit(i, len(col))
				if lastEnd > lastStart {
					prev := s.bytes[lastStart:lastEnd]
					if uint64(len(s.bytes))+uint64(len(prev)) > math.MaxUint32 {
						return false
					}
					prevStart := uint32(len(s.bytes))
					s.bytes = append(s.bytes, prev...)
					lastStart = prevStart
					lastEnd = uint32(len(s.bytes))
				}
				s.ends[i] = lastEnd
				continue
			}
			raw, ok := isCSB2CleanString(&col[i])
			if !ok || uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			lastStart = uint32(len(s.bytes))
			s.bytes = append(s.bytes, raw...)
			lastEnd = uint32(len(s.bytes))
			s.ends[i] = lastEnd
		}
		s.rows = len(col)
		return true
	case xcbColBool:
		s.bools = growZeroBitmap(s.bools[:0], len(col))
		clear(s.bools)
		for i := firstNonNull; i < len(col); i++ {
			if col[i].IsNull() {
				s.setNullBit(i, len(col))
				continue
			}
			bv, ok := col[i].Bool()
			if !ok {
				return false
			}
			if bv {
				bitmapSet(s.bools, i)
			}
		}
		s.rows = len(col)
		return true
	default:
		return false
	}
}
