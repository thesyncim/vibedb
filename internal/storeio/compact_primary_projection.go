package storeio

import (
	"encoding/binary"
	"math"
	"strconv"
)

// UnifiedProjectionMaxShapes is the largest shape set admitted by the
// bounded projection lane.  The query layer owns arrays of this size and the
// durable wrapper never replaces undersized caller storage with hidden
// allocations.
const UnifiedProjectionMaxShapes = compactStreamRestart

// UnifiedProjectionField is one selected scalar borrowed for one callback.
// JSON is either backed by the caller's projection scratch or borrowed directly
// from a compact dictionary entry, as indicated by Kind. Integer values carry
// their decoded int64 directly and therefore have no JSON spelling until a
// caller asks AppendJSON to format one. Missing fields have neither.
type UnifiedProjectionFieldKind uint8

const (
	// UnifiedProjectionFieldJSON is a value rendered into the caller's bounded
	// projection scratch. It is the zero value so old raw-field construction
	// remains a valid fallback representation.
	UnifiedProjectionFieldJSON UnifiedProjectionFieldKind = iota
	// UnifiedProjectionFieldBorrowedJSON borrows the exact bytes of a stored
	// dictionary entry. The bytes remain valid only until the callback returns.
	UnifiedProjectionFieldBorrowedJSON
	// UnifiedProjectionFieldInteger carries a native compact integer without
	// rendering its canonical JSON spelling.
	UnifiedProjectionFieldInteger
	// UnifiedProjectionFieldMissing represents an absent path. JSON is nil so
	// query materialization can preserve the missing/null distinction.
	UnifiedProjectionFieldMissing
)

type UnifiedProjectionField struct {
	JSON    []byte
	Integer int64
	Kind    UnifiedProjectionFieldKind
}

// AppendJSON appends the field's JSON representation to dst. Integer fields
// are formatted into caller-owned storage; borrowed and scratch-backed JSON is
// copied as-is. A missing field appends nothing, matching its nil JSON view.
func (f UnifiedProjectionField) AppendJSON(dst []byte) []byte {
	switch f.Kind {
	case UnifiedProjectionFieldInteger:
		return strconv.AppendInt(dst, f.Integer, 10)
	case UnifiedProjectionFieldMissing:
		return dst
	default:
		return append(dst, f.JSON...)
	}
}

// ScratchBytes reports the bytes that live in the caller's projection value
// scratch. Dictionary entries borrow page bytes and native/missing fields use
// no value scratch at all.
func (f UnifiedProjectionField) ScratchBytes() int {
	if f.Kind != UnifiedProjectionFieldJSON {
		return 0
	}
	return len(f.JSON)
}

// UnifiedProjectionShapeWorkspace is caller-owned metadata for one compact
// shape. The fields are private so page-backed stream views cannot escape the
// storage callback through a durable wrapper.
type UnifiedProjectionShapeWorkspace struct {
	rows        int
	start       int
	prepared    bool
	unsupported bool
	union       bool
	raw         bool
}

type compactProjectionSequentialState struct {
	next   int
	cursor int
	value  int64
	width  int
}

// UnifiedProjectionStreamWorkspace is one caller-owned slot for a shape's
// selected scalar stream. It is exported as a storage-neutral type so query
// execution can preallocate a flat stream arena without knowing its layout.
type UnifiedProjectionStreamWorkspace struct {
	hole  int
	view  compactStreamView
	state compactProjectionSequentialState
}

func compactProjectionSafeAdd2(a, b int) (int, bool) {
	if a < 0 || b < 0 || a > math.MaxInt-b {
		return 0, false
	}
	return a + b, true
}

func compactProjectionSafeAdd3(a, b, c int) (int, bool) {
	n, ok := compactProjectionSafeAdd2(a, b)
	if !ok {
		return 0, false
	}
	return compactProjectionSafeAdd2(n, c)
}

// projectionValueLen computes the final length and peak scratch demand.
// Check both before appending so a large value cannot grow the borrowed
// buffer and invalidate earlier fields in the same row.
func (v *compactStreamView) projectionValueLen(row int) (length, peak int, ok bool) {
	if row < 0 || row >= v.count {
		return 0, 0, false
	}
	switch v.kind {
	case compactStreamDictionary:
		id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
		value, ok := v.dictionaryEntry(id)
		if !ok {
			return 0, 0, false
		}
		return len(value), len(value), true
	case compactStreamFront:
		block := row / compactStreamRestart
		if block < 0 || block*4+4 > len(v.data) {
			return 0, 0, false
		}
		cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
		if cursor < 0 || cursor > len(v.data) {
			return 0, 0, false
		}
		length, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok || n <= 0 || n > len(v.data)-cursor ||
			length > uint64(len(v.data)-cursor-n) {
			return 0, 0, false
		}
		cursor += n + int(length)
		current := int(length)
		peak := current
		for at := block*compactStreamRestart + 1; at <= row; at++ {
			if cursor >= len(v.data) {
				return 0, 0, false
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				var n int
				var ok bool
				var p, s uint64
				p, n, ok = readCompactUvarint(v.data[cursor:])
				if !ok || n <= 0 || n > len(v.data)-cursor || p > uint64(math.MaxInt) {
					return 0, 0, false
				}
				cursor += n
				s, n, ok = readCompactUvarint(v.data[cursor:])
				if !ok || n <= 0 || n > len(v.data)-cursor || s > uint64(math.MaxInt) {
					return 0, 0, false
				}
				cursor += n
				prefix, suffix = int(p), int(s)
			}
			if prefix < 0 || prefix > current || suffix > len(v.data)-cursor {
				return 0, 0, false
			}
			var next int
			next, ok = compactProjectionSafeAdd2(prefix, suffix)
			if !ok {
				return 0, 0, false
			}
			current = next
			if current > peak {
				peak = current
			}
			cursor += suffix
		}
		return current, peak, true
	case compactStreamFOR:
		if v.width == 64 {
			return 0, 0, false
		}
		value, ok := unifiedIntegerFORValue(*v, row)
		if !ok {
			return 0, 0, false
		}
		nDigits := canonicalIntRenderedLen(value)
		return nDigits, nDigits, true
	case compactStreamDelta:
		value, ok := unifiedDeltaIntegerValue(*v, row)
		if !ok {
			return 0, 0, false
		}
		nDigits := canonicalIntRenderedLen(value)
		return nDigits, nDigits, true
	case compactStreamDeltaPack:
		value, ok := unifiedPackedDeltaIntegerValue(*v, row)
		if !ok {
			return 0, 0, false
		}
		nDigits := canonicalIntRenderedLen(value)
		return nDigits, nDigits, true
	case compactStreamDate:
		if v.width > 32 || len(v.data) < 4 {
			return 0, 0, false
		}
		return 12, 12, true // quoted YYYY-MM-DD
	case compactStreamPrefixInt, compactStreamRankAffine:
		if len(v.data) < 2 {
			return 0, 0, false
		}
		value, ok := v.prefixInteger(row)
		if !ok || value < 0 {
			return 0, 0, false
		}
		prefix, okPrefix := v.dictionaryEntry(0)
		suffix, okSuffix := v.dictionaryEntry(1)
		if !okPrefix || !okSuffix {
			return 0, 0, false
		}
		width := canonicalIntRenderedLen(value)
		if v.data[0]&1 != 0 {
			if len(v.data) < 2 || int(v.data[1]) < width {
				return 0, 0, false
			}
			width = int(v.data[1])
		}
		length, ok := compactProjectionSafeAdd3(len(prefix), width, len(suffix))
		return length, length, ok
	case compactStreamAlphabet:
		_, prefix, suffix, ok := v.alphabetParts()
		if !ok {
			return 0, 0, false
		}
		block := row / compactStreamRestart
		base, lengths, _, rows, width := v.alphabetBlock(block)
		if row%compactStreamRestart >= rows {
			return 0, 0, false
		}
		delta := compactReadBits(lengths, (row%compactStreamRestart)*width, width)
		if delta > math.MaxUint64-base {
			return 0, 0, false
		}
		length := base + delta
		if length > uint64(math.MaxInt) {
			return 0, 0, false
		}
		lengthInt, ok := compactProjectionSafeAdd3(len(prefix), int(length), len(suffix))
		return lengthInt, lengthInt, ok
	case compactStreamStructural:
		var col StructuralColumn
		if err := col.open(v.data, false); err != nil {
			return 0, 0, false
		}
		n, ok := col.rowLen(row)
		if !ok {
			return 0, 0, false
		}
		if col.kind != StructuralALP && col.kind != StructuralVRT1 {
			n, ok = compactProjectionSafeAdd2(n, 2)
		}
		return n, n, ok
	case compactStreamDictFSST:
		if v.dict == nil {
			return 0, 0, false
		}
		var col TableDictFSSTColumn
		if !v.dict.openFSSTColumnAdmitted(v.data, &col) {
			return 0, 0, false
		}
		n, ok := col.decodedLen(row)
		if !ok {
			return 0, 0, false
		}
		n, ok = compactProjectionSafeAdd2(n, 2)
		return n, n, ok
	}
	return 0, 0, false
}

// projectionDictionaryEntry returns the exact JSON bytes stored in one
// dictionary stream. The entry is page-backed and remains valid for the leaf
// callback's lifetime, so callers can publish it without copying through the
// projection value scratch.
func (v *compactStreamView) projectionDictionaryEntry(
	row int,
) ([]byte, bool) {
	if v == nil || v.kind != compactStreamDictionary || row < 0 || row >= v.count {
		return nil, false
	}
	id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
	return v.dictionaryEntry(id)
}

// seed initializes the projection cursor at the restart preceding row.
func (s *compactProjectionSequentialState) seed(
	v *compactStreamView, row int,
) bool {
	if s == nil || v == nil || row < 0 || row >= v.count {
		return false
	}
	prefix := 0
	packed := false
	switch v.kind {
	case compactStreamDelta:
	case compactStreamDeltaPack:
		packed = true
	case compactStreamPrefixInt, compactStreamRankAffine:
		if len(v.data) < 2 || v.data[0]&2 != 0 {
			return false
		}
		prefix = 2
		packed = v.data[0]&4 != 0
	default:
		return false
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	block := row / compactStreamRestart
	if block < 0 || block >= blocks || blocks > (len(v.data)-prefix)/4 {
		return false
	}
	at := prefix + block*4
	if at < prefix || at+4 > len(v.data) {
		return false
	}
	cursor := int(binary.LittleEndian.Uint32(v.data[at:]))
	header := prefix + blocks*4
	if cursor < header || cursor > len(v.data)-8 {
		return false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	cursor += 8
	width := 0
	if packed {
		if cursor >= len(v.data) {
			return false
		}
		width = int(v.data[cursor])
		if width > 64 {
			return false
		}
		cursor++
		rows := min(compactStreamRestart, v.count-block*compactStreamRestart)
		bits := (rows - 1) * width
		packedBytes := (bits + 7) / 8
		if packedBytes < 0 || packedBytes > len(v.data)-cursor {
			return false
		}
	}
	s.next = block * compactStreamRestart
	s.cursor = cursor
	s.value = value
	s.width = width
	return true
}

func (s *compactProjectionSequentialState) advance(
	v *compactStreamView,
) bool {
	if s == nil || v == nil || s.next < 0 || s.next+1 >= v.count {
		return false
	}
	block := s.next / compactStreamRestart
	if (s.next+1)/compactStreamRestart != block {
		return false
	}
	switch v.kind {
	case compactStreamDeltaPack,
		compactStreamPrefixInt:
		if v.kind == compactStreamPrefixInt && len(v.data) < 2 {
			return false
		}
		packed := v.kind == compactStreamDeltaPack || v.data[0]&4 != 0
		if packed {
			within := s.next - block*compactStreamRestart
			if s.width < 0 || s.width > 64 || within < 0 ||
				(s.width != 0 && within > math.MaxInt/s.width) {
				return false
			}
			bit := within * s.width
			available := len(v.data) - s.cursor
			if available < 0 || bit > math.MaxInt-s.width ||
				uint64(bit+s.width) > uint64(available)*8 {
				return false
			}
			var u uint64
			if s.width <= 56 {
				byteAt := bit >> 3
				if byteAt+8 <= available {
					u = (binary.LittleEndian.Uint64(v.data[s.cursor+byteAt:]) >> uint(bit&7)) & ((uint64(1) << uint(s.width)) - 1)
				} else {
					u = compactReadBits(v.data[s.cursor:], bit, s.width)
				}
			} else {
				u = compactReadBits(v.data[s.cursor:], bit, s.width)
			}
			delta := int64(u>>1) ^ -int64(u&1)
			value, ok := unifiedCheckedIntegerAdd(s.value, delta)
			if !ok {
				return false
			}
			s.value = value
			s.next++
			return true
		}
	case compactStreamDelta:
	default:
		return false
	}
	if s.cursor < 0 || s.cursor >= len(v.data) {
		return false
	}
	var u uint64
	var n int
	if b := v.data[s.cursor]; b < 0x80 {
		u = uint64(b)
		n = 1
	} else {
		var ok bool
		u, n, ok = readCompactUvarint(v.data[s.cursor:])
		if !ok || n <= 0 || n > len(v.data)-s.cursor {
			return false
		}
	}
	delta := int64(u>>1) ^ -int64(u&1)
	value, ok := unifiedCheckedIntegerAdd(s.value, delta)
	if !ok {
		return false
	}
	s.cursor += n
	s.value = value
	s.next++
	return true
}

func (s *compactProjectionSequentialState) integerAt(
	v *compactStreamView, row int,
) (int64, bool) {
	if s == nil || v == nil || row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	blockStart := block * compactStreamRestart
	if s.next < blockStart || s.next > row || s.next < 0 {
		if !s.seed(v, row) {
			return 0, false
		}
	}
	for s.next < row {
		if !s.advance(v) {
			return 0, false
		}
	}
	return s.value, s.next == row
}

// projectionIntegerValue recognizes only the integer streams whose
// validated compact representation can be consumed as an int64 directly.
// Width-64 FOR remains on the generic render path because its packed deltas
// do not preserve signed ordering for this bounded lane.
func (v *compactStreamView) projectionIntegerValue(
	row int, state *compactProjectionSequentialState,
) (int64, bool) {
	if v == nil {
		return 0, false
	}
	switch v.kind {
	case compactStreamRankAffine:
		if v.rankAffineIsNumber() {
			return v.rankAffineInteger(row)
		}
		return 0, false
	case compactStreamFOR:
		if v.width == 64 {
			return 0, false
		}
		return unifiedIntegerFORValue(*v, row)
	case compactStreamDelta, compactStreamDeltaPack:
		return state.integerAt(v, row)
	default:
		return 0, false
	}
}

// projectionPrefixFieldAt renders a PrefixInt row after its restart
// state has decoded the numeric component. Prefix and suffix bytes are copied
// exactly once into bounded value scratch; the random value-length walk is no
// longer repeated by appendValue.
func (v *compactStreamView) projectionPrefixFieldAt(
	row int, valueScratch []byte,
	field *UnifiedProjectionField, state *compactProjectionSequentialState,
) ([]byte, bool) {
	var value int64
	var ok bool
	if len(v.data) < 2 {
		return valueScratch, false
	}
	if v.data[0]&2 != 0 {
		value, ok = v.prefixInteger(row)
	} else {
		value, ok = state.integerAt(v, row)
	}
	if !ok || value < 0 {
		return valueScratch, false
	}
	prefix, prefixOK := v.dictionaryEntry(0)
	suffix, suffixOK := v.dictionaryEntry(1)
	if !prefixOK || !suffixOK {
		return valueScratch, false
	}
	if v.bareIntegerSpelling(value, prefix, suffix) {
		*field = UnifiedProjectionField{
			Integer: value,
			Kind:    UnifiedProjectionFieldInteger,
		}
		return valueScratch, true
	}
	digits := canonicalIntRenderedLen(value)
	width := digits
	if v.data[0]&1 != 0 {
		width = int(v.data[1])
		if width < digits {
			return valueScratch, false
		}
	}
	if len(prefix) > math.MaxInt-width ||
		len(prefix)+width > math.MaxInt-len(suffix) {
		return valueScratch, false
	}
	total := len(prefix) + width + len(suffix)
	start := len(valueScratch)
	if total > cap(valueScratch)-start {
		return valueScratch, false
	}
	valueScratch = append(valueScratch, prefix...)
	digitsStart := len(valueScratch)
	if width == 8 && v.data[0]&1 != 0 && value < 100_000_000 {
		valueScratch = appendFixedUint8(valueScratch, uint32(value))
	} else if value < 1_000_000 {
		valueScratch = appendCanonicalUint6(valueScratch, uint64(value))
	} else {
		valueScratch = strconv.AppendUint(valueScratch, uint64(value), 10)
	}
	n := len(valueScratch) - digitsStart
	if n > width {
		return valueScratch, false
	}
	if n < width {
		gap := width - n
		for range gap {
			valueScratch = append(valueScratch, 0)
		}
		copy(valueScratch[digitsStart+gap:], valueScratch[digitsStart:digitsStart+n])
		for at := digitsStart; at < digitsStart+gap; at++ {
			valueScratch[at] = '0'
		}
	}
	valueScratch = append(valueScratch, suffix...)
	if len(valueScratch)-start != total {
		return valueScratch, false
	}
	*field = UnifiedProjectionField{
		JSON: valueScratch[start:],
		Kind: UnifiedProjectionFieldJSON,
	}
	return valueScratch, true
}
