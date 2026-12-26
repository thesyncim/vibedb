package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
)

type compactStreamView struct {
	kind      uint8
	width     uint8
	count     int
	dictCount int
	dictDir   []byte
	dictData  []byte
	data      []byte
	encoded   int
	dict      *TableDict
}

func openCompactStream(src []byte) (compactStreamView, error) {
	return openCompactStreamWithDict(src, nil)
}

func openCompactStreamWithDict(src []byte, dict *TableDict) (compactStreamView, error) {
	corrupt := func(what string) (compactStreamView, error) {
		return compactStreamView{}, fmt.Errorf("%w: compact stream %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if len(src) < compactStreamHeader {
		return corrupt("header")
	}
	kind := src[0]
	width := src[1]
	if kind >= compactStreamKindLimit {
		return corrupt("kind")
	}
	count := int(binary.LittleEndian.Uint32(src[4:]))
	dictCount := int(binary.LittleEndian.Uint16(src[2:]))
	dictBytes := int(binary.LittleEndian.Uint16(src[8:]))
	dataBytes := int(binary.LittleEndian.Uint16(src[10:]))
	dirBytes := 2 * dictCount
	total64 := uint64(compactStreamHeader) + uint64(dirBytes) +
		uint64(dictBytes) + uint64(dataBytes)
	if total64 > uint64(len(src)) {
		return corrupt("section bounds")
	}
	total := int(total64)
	v := compactStreamView{
		kind: kind, width: width, count: count, dictCount: dictCount,
		dictDir:  src[compactStreamHeader : compactStreamHeader+dirBytes],
		dictData: src[compactStreamHeader+dirBytes : compactStreamHeader+dirBytes+dictBytes],
		data:     src[compactStreamHeader+dirBytes+dictBytes : total], encoded: total,
		dict: dict,
	}
	previous := uint32(0)
	for id := 0; id < dictCount; id++ {
		end := uint32(binary.LittleEndian.Uint16(v.dictDir[id*2:]))
		if end < previous || uint64(end) > uint64(len(v.dictData)) {
			return corrupt("dictionary directory")
		}
		previous = end
	}
	if dictCount == 0 && len(v.dictData) != 0 ||
		dictCount != 0 && int(previous) != len(v.dictData) {
		return corrupt("dictionary length")
	}
	if err := v.validate(); err != nil {
		return compactStreamView{}, err
	}
	return v, nil
}

// admittedCompactStream reconstructs a stream whose complete grammar was
// already proven by CompactPrimaryStripe admission. It repeats only bounded
// section arithmetic so point reads and scans do not re-walk the stream.
func admittedCompactStream(src []byte) (compactStreamView, bool) {
	return admittedCompactStreamWithDict(src, nil)
}

func admittedCompactStreamWithDict(src []byte, dict *TableDict) (compactStreamView, bool) {
	if len(src) < compactStreamHeader {
		return compactStreamView{}, false
	}
	dictCount := int(binary.LittleEndian.Uint16(src[2:]))
	dictBytes := int(binary.LittleEndian.Uint16(src[8:]))
	dataBytes := int(binary.LittleEndian.Uint16(src[10:]))
	dirBytes := 2 * dictCount
	total64 := uint64(compactStreamHeader) + uint64(dirBytes) +
		uint64(dictBytes) + uint64(dataBytes)
	if total64 > uint64(len(src)) {
		return compactStreamView{}, false
	}
	total := int(total64)
	return compactStreamView{
		kind: src[0], width: src[1],
		count: int(binary.LittleEndian.Uint32(src[4:])), dictCount: dictCount,
		dictDir:  src[compactStreamHeader : compactStreamHeader+dirBytes],
		dictData: src[compactStreamHeader+dirBytes : compactStreamHeader+dirBytes+dictBytes],
		data:     src[compactStreamHeader+dirBytes+dictBytes : total], encoded: total,
		dict: dict,
	}, true
}

func (v *compactStreamView) dictionaryEntry(id int) ([]byte, bool) {
	if id < 0 || id >= v.dictCount {
		return nil, false
	}
	start := uint32(0)
	if id != 0 {
		start = uint32(binary.LittleEndian.Uint16(v.dictDir[(id-1)*2:]))
	}
	end := uint32(binary.LittleEndian.Uint16(v.dictDir[id*2:]))
	if end < start || uint64(end) > uint64(len(v.dictData)) {
		return nil, false
	}
	return v.dictData[start:end:end], true
}

func (v compactStreamView) validate() error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact stream %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	bitsBytes := func(prefix, width int) (int, bool) {
		if width < 0 || width > 64 {
			return 0, false
		}
		n := uint64(prefix) + (uint64(v.count)*uint64(width)+7)/8
		return int(n), n <= uint64(^uint(0)>>1)
	}
	switch v.kind {
	case compactStreamDictionary:
		if v.dictCount == 0 && v.count != 0 ||
			v.width != uint8(bits.Len(uint(max(0, v.dictCount-1)))) {
			return corrupt("dictionary geometry")
		}
		need, ok := bitsBytes(0, int(v.width))
		if !ok || need != len(v.data) {
			return corrupt("dictionary ids")
		}
		for row := 0; row < v.count; row++ {
			if compactReadBits(v.data, row*int(v.width), int(v.width)) >= uint64(v.dictCount) {
				return corrupt("dictionary id")
			}
		}
	case compactStreamFront:
		if v.width != 0 || v.dictCount != 0 {
			return corrupt("front metadata")
		}
		restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
		cursor := 4 * restarts
		if cursor > len(v.data) {
			return corrupt("front restart table")
		}
		previousLength := 0
		for row := 0; row < v.count; row++ {
			if row%compactStreamRestart == 0 {
				if int(binary.LittleEndian.Uint32(v.data[(row/compactStreamRestart)*4:])) != cursor {
					return corrupt("front restart offset")
				}
				length, n, ok := readCompactUvarint(v.data[cursor:])
				if !ok || length > uint64(len(v.data)-cursor-n) {
					return corrupt("front restart value")
				}
				cursor += n + int(length)
				previousLength = int(length)
				continue
			}
			if cursor >= len(v.data) {
				return corrupt("front tuple")
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				p, n, ok := readCompactUvarint(v.data[cursor:])
				if !ok {
					return corrupt("front prefix")
				}
				cursor += n
				s, n, ok := readCompactUvarint(v.data[cursor:])
				if !ok {
					return corrupt("front suffix")
				}
				cursor += n
				if p > uint64(^uint(0)>>1) || s > uint64(^uint(0)>>1) {
					return corrupt("front tuple width")
				}
				prefix, suffix = int(p), int(s)
			}
			if prefix > previousLength || suffix > len(v.data)-cursor {
				return corrupt("front value bounds")
			}
			cursor += suffix
			previousLength = prefix + suffix
		}
		if cursor != len(v.data) {
			return corrupt("front trailing bytes")
		}
	case compactStreamFOR:
		if v.dictCount != 0 {
			return corrupt("FOR dictionary")
		}
		need, ok := bitsBytes(8, int(v.width))
		if !ok || need != len(v.data) {
			return corrupt("FOR data")
		}
	case compactStreamDelta:
		if v.width != 0 || v.dictCount != 0 || !validateCompactRestartVarints(v.data, v.count, 0) {
			return corrupt("delta data")
		}
	case compactStreamDeltaPack:
		if v.width != 0 || v.dictCount != 0 || !validateCompactPackedDeltas(v.data, v.count, 0) {
			return corrupt("packed delta data")
		}
	case compactStreamDate:
		if v.dictCount != 0 || v.width > 32 {
			return corrupt("date metadata")
		}
		need, ok := bitsBytes(4, int(v.width))
		if !ok || need != len(v.data) {
			return corrupt("date data")
		}
		if v.count != 0 {
			base := uint64(binary.LittleEndian.Uint32(v.data))
			maxDelta := uint64(0)
			if v.width != 0 {
				maxDelta = uint64(1)<<v.width - 1
			}
			if base+maxDelta >= uint64(compactDaysBeforeYear(10_000)) {
				return corrupt("date range")
			}
		}
	case compactStreamRankAffine:
		if !v.validRankAffine() {
			return corrupt("rank-affine data")
		}
	case compactStreamStructural:
		if v.width != 0 || v.dictCount != 0 {
			return corrupt("structural metadata")
		}
		var col StructuralColumn
		if err := openStructuralColumnInto(&col, v.data, true); err != nil || col.rows != v.count || col.kind == StructuralRaw {
			return corrupt("structural data")
		}
	case compactStreamDictFSST:
		if v.width != 0 || v.dictCount != 0 || v.dict == nil {
			return corrupt("dict-fsst metadata")
		}
		var col TableDictFSSTColumn
		if err := v.dict.OpenFSSTColumn(v.data, &col); err != nil || col.rows != v.count {
			return corrupt("dict-fsst data")
		}
	case compactStreamCrossDelta:
		if !v.validateCrossDeltaSyntax() {
			return corrupt("cross-delta data")
		}
	case compactStreamCrossFD:
		if !v.validateCrossFDSyntax() {
			return corrupt("cross-fd data")
		}
	case compactStreamPrefixInt:
		if v.width != 0 || v.dictCount != 2 || len(v.data) < 2 ||
			v.data[0] > 7 || v.data[0]&6 == 6 ||
			v.data[0]&1 == 0 && v.data[1] != 0 ||
			v.data[0]&1 != 0 && v.data[1] == 0 {
			return corrupt("prefix-integer data")
		}
		if !v.prefixIntAffixesValid() {
			return corrupt("prefix-integer affix")
		}
		if v.data[0]&2 != 0 {
			if len(v.data) != 18 {
				return corrupt("linear prefix-integer data")
			}
			if !v.prefixIntLinearValuesValid() {
				return corrupt("linear prefix-integer value")
			}
		} else {
			if v.data[0]&4 != 0 {
				if !validateCompactPackedDeltas(v.data, v.count, 2) {
					return corrupt("packed prefix-integer data")
				}
			} else if !validateCompactRestartVarints(v.data, v.count, 2) {
				return corrupt("prefix-integer restart data")
			}
			if !v.prefixIntValuesValid() {
				return corrupt("prefix-integer value")
			}
		}
	case compactStreamAlphabet:
		alphabet, _, _, ok := v.alphabetParts()
		if !ok || len(alphabet) == 0 || len(alphabet) > 64 ||
			v.width != uint8(bits.Len(uint(len(alphabet)-1))) {
			return corrupt("alphabet metadata")
		}
		for at := 1; at < len(alphabet); at++ {
			if alphabet[at-1] >= alphabet[at] {
				return corrupt("alphabet order")
			}
		}
		if !validateCompactAlphabet(v.data, v.count, int(v.width), len(alphabet)) {
			return corrupt("alphabet data")
		}
	default:
		return corrupt("kind")
	}
	return nil
}

func (v compactStreamView) alphabetParts() (
	alphabet, prefix, suffix []byte,
	ok bool,
) {
	if v.kind != compactStreamAlphabet || v.dictCount != 1 && v.dictCount != 3 {
		return nil, nil, nil, false
	}
	alphabetEnd := int(binary.LittleEndian.Uint16(v.dictDir))
	alphabet = v.dictData[:alphabetEnd:alphabetEnd]
	if v.dictCount == 3 {
		prefixEnd := int(binary.LittleEndian.Uint16(v.dictDir[2:]))
		prefix = v.dictData[alphabetEnd:prefixEnd:prefixEnd]
		suffix = v.dictData[prefixEnd:len(v.dictData):len(v.dictData)]
	}
	return alphabet, prefix, suffix, true
}

func (v compactStreamView) alphabetBlock(
	block int,
) (base uint64, lengths []byte, packedBit, rows, width int) {
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	base, n, _ := readCompactUvarint(v.data[cursor:])
	cursor += n
	width = int(v.data[cursor])
	cursor++
	rows = min(compactStreamRestart, v.count-block*compactStreamRestart)
	lengthBytes := (rows*width + 7) / 8
	lengths = v.data[cursor : cursor+lengthBytes]
	packedBit = (cursor + lengthBytes) * 8
	return base, lengths, packedBit, rows, width
}

func validateCompactAlphabet(data []byte, count, width, alphabet int) bool {
	blocks := (count + compactStreamRestart - 1) / compactStreamRestart
	cursor := 4 * blocks
	if cursor > len(data) {
		return false
	}
	// A full 2^width alphabet admits every packed code by construction. Keep
	// validating each block's offsets, lengths, and packed-byte bounds, but
	// avoid the per-character range scan in that case. Non-power-of-two
	// alphabets still require the complete code check below.
	fullDomain := width >= 0 && width < 64 && uint64(alphabet) == uint64(1)<<uint(width)
	for block := 0; block < blocks; block++ {
		if int(binary.LittleEndian.Uint32(data[block*4:])) != cursor {
			return false
		}
		base, n, ok := readCompactUvarint(data[cursor:])
		if !ok || base > CommonPrimaryLeafMaxExtentBytes {
			return false
		}
		cursor += n
		if cursor >= len(data) {
			return false
		}
		lengthWidth := int(data[cursor])
		cursor++
		rows := min(compactStreamRestart, count-block*compactStreamRestart)
		lengthBytes := (rows*lengthWidth + 7) / 8
		if lengthWidth > 64 || lengthBytes > len(data)-cursor {
			return false
		}
		lengths := data[cursor : cursor+lengthBytes]
		cursor += lengthBytes
		characters := 0
		for row := range rows {
			length := base + compactReadBits(lengths, row*lengthWidth, lengthWidth)
			if length > CommonPrimaryLeafMaxExtentBytes ||
				length > uint64(^uint(0)>>1)-uint64(characters) {
				return false
			}
			characters += int(length)
		}
		packed := (characters*width + 7) / 8
		if packed > len(data)-cursor {
			return false
		}
		if !fullDomain {
			for at := 0; at < characters; at++ {
				if compactReadBits(data[cursor:cursor+packed], at*width, width) >= uint64(alphabet) {
					return false
				}
			}
		}
		cursor += packed
	}
	return cursor == len(data)
}

func validateCompactPackedDeltas(data []byte, count, prefix int) bool {
	blocks := (count + compactStreamRestart - 1) / compactStreamRestart
	cursor := prefix + 4*blocks
	if cursor > len(data) {
		return false
	}
	for block := 0; block < blocks; block++ {
		if int(binary.LittleEndian.Uint32(data[prefix+block*4:])) != cursor || len(data)-cursor < 9 {
			return false
		}
		width := int(data[cursor+8])
		if width > 64 {
			return false
		}
		rows := min(compactStreamRestart, count-block*compactStreamRestart)
		cursor += 9 + ((rows-1)*width+7)/8
		if cursor > len(data) {
			return false
		}
	}
	return cursor == len(data)
}

func validateCompactRestartVarints(data []byte, count, prefix int) bool {
	restarts := (count + compactStreamRestart - 1) / compactStreamRestart
	cursor := prefix + 4*restarts
	if cursor > len(data) {
		return false
	}
	for row := 0; row < count; row++ {
		if row%compactStreamRestart == 0 {
			if int(binary.LittleEndian.Uint32(data[prefix+(row/compactStreamRestart)*4:])) != cursor ||
				len(data)-cursor < 8 {
				return false
			}
			cursor += 8
			continue
		}
		_, n, ok := readCompactUvarint(data[cursor:])
		if !ok {
			return false
		}
		cursor += n
	}
	return cursor == len(data)
}

func (v compactStreamView) appendValue(dst []byte, row int) ([]byte, bool) {
	if row < 0 || row >= v.count {
		return dst, false
	}
	start := len(dst)
	switch v.kind {
	case compactStreamDictionary:
		id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
		value, ok := v.dictionaryEntry(id)
		if !ok {
			return dst, false
		}
		return append(dst, value...), true
	case compactStreamFront:
		block := row / compactStreamRestart
		cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
		length, n, _ := readCompactUvarint(v.data[cursor:])
		cursor += n
		dst = append(dst, v.data[cursor:cursor+int(length)]...)
		cursor += int(length)
		for at := block * compactStreamRestart; at < row; at++ {
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				p, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				s, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				prefix, suffix = int(p), int(s)
			}
			dst = dst[:start+prefix]
			dst = append(dst, v.data[cursor:cursor+suffix]...)
			cursor += suffix
		}
		return dst, true
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		value := base + int64(compactReadBits(v.data[8:], row*int(v.width), int(v.width)))
		return AppendCanonicalInt(dst, value), true
	case compactStreamDelta:
		value := int64(0)
		if decoded, ok := v.restartInteger(row, 0); ok {
			value = decoded
		} else {
			return dst, false
		}
		return AppendCanonicalInt(dst, value), true
	case compactStreamDeltaPack:
		value, ok := v.packedDeltaInteger(row)
		if !ok {
			return dst, false
		}
		return AppendCanonicalInt(dst, value), true
	case compactStreamDate:
		base := int32(binary.LittleEndian.Uint32(v.data))
		value := base + int32(compactReadBits(v.data[4:], row*int(v.width), int(v.width)))
		return appendCompactDate(dst, value), true
	case compactStreamPrefixInt, compactStreamRankAffine:
		value, ok := v.prefixInteger(row)
		if !ok {
			return dst, false
		}
		return v.appendPrefixInteger(dst, value)
	case compactStreamAlphabet:
		return v.appendAlphabetValue(dst, row)
	case compactStreamStructural:
		if out, handled, ok := appendStructuralFSSTQuotedAdmitted(dst, v.data, row); handled {
			if !ok {
				return out[:start], false
			}
			return out, true
		}
		var col StructuralColumn
		if err := openStructuralColumnInto(&col, v.data, false); err != nil {
			return dst[:start], false
		}
		quoted := col.kind != StructuralALP && col.kind != StructuralVRT1
		if quoted {
			dst = append(dst, '"')
		}
		var err error
		if dst, err = col.DecodeRow(dst, row); err != nil {
			return dst[:start], false
		}
		if quoted {
			dst = append(dst, '"')
		}
		return dst, true
	case compactStreamDictFSST:
		if v.dict == nil {
			return dst[:start], false
		}
		var col TableDictFSSTColumn
		if !v.dict.openFSSTColumnAdmitted(v.data, &col) {
			return dst[:start], false
		}
		dst = append(dst, '"')
		var err error
		if dst, err = col.DecodeRowInto(dst, row); err != nil {
			return dst[:start], false
		}
		return append(dst, '"'), true
	}
	return dst, false
}

func (v compactStreamView) appendAlphabetValue(dst []byte, row int) ([]byte, bool) {
	if v.kind != compactStreamAlphabet || row < 0 || row >= v.count {
		return dst, false
	}
	if _, _, _, ok := v.alphabetParts(); !ok {
		return dst, false
	}
	// Prime only the lengths preceding this row, then share the bounded
	// word/SIMD renderer with scans. A failed seek leaves the sentinel intact;
	// never re-enter random decoding through the sequential fallback.
	state := compactStreamSequentialState{next: -1}
	state.seek(&v, row)
	if state.next != row {
		return dst, false
	}
	return state.appendAlphabet(dst, &v, row)
}

// appendPrefixInteger appends the text of a stream of numbered names for one
// of its numbers.
func (v *compactStreamView) appendPrefixInteger(dst []byte, value int64) ([]byte, bool) {
	if value < 0 {
		return dst, false
	}
	prefix, _ := v.dictionaryEntry(0)
	suffix, _ := v.dictionaryEntry(1)
	if v.data[0]&1 != 0 {
		width := int(v.data[1])
		if width > 0 && width <= 20 {
			start := len(dst)
			total := len(prefix) + width + len(suffix)
			if cap(dst)-start < total {
				dst = slices.Grow(dst, total)
			}
			dst = dst[:start+total]
			copy(dst[start:], prefix)
			u := uint64(value)
			floor := start + len(prefix)
			pos := floor + width
			for pos-floor >= 2 {
				pair := u % 100
				u /= 100
				pos -= 2
				dst[pos] = canonicalDecimalPairs[pair*2]
				dst[pos+1] = canonicalDecimalPairs[pair*2+1]
			}
			if pos > floor {
				dst[floor] = byte('0' + u%10)
				u /= 10
			}
			if u != 0 {
				return dst[:start], false
			}
			copy(dst[floor+width:], suffix)
			return dst, true
		}
	}
	start := len(dst)
	dst = append(dst, prefix...)
	digits := len(dst)
	dst = strconv.AppendUint(dst, uint64(value), 10)
	if v.data[0]&1 != 0 {
		width := int(v.data[1])
		n := len(dst) - digits
		if n > width {
			return dst[:start], false
		}
		if n < width {
			gap := width - n
			dst = slices.Grow(dst, gap)[:digits+width]
			copy(dst[digits+gap:digits+width], dst[digits:digits+n])
			for at := digits; at < digits+gap; at++ {
				dst[at] = '0'
			}
		}
	}
	return append(dst, suffix...), true
}

func (v compactStreamView) prefixInteger(row int) (int64, bool) {
	if v.kind != compactStreamPrefixInt {
		return v.rankAffineInteger(row)
	}
	if row < 0 || row >= v.count || len(v.data) < 2 {
		return 0, false
	}
	if v.data[0]&2 == 0 {
		if v.data[0]&4 != 0 {
			return v.packedDeltaIntegerAt(row, 2)
		}
		return v.restartInteger(row, 2)
	}
	if len(v.data) != 18 {
		return 0, false
	}
	first := int64(binary.LittleEndian.Uint64(v.data[2:]))
	delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
	return first + int64(row)*delta, true
}

func (v compactStreamView) findPrefixInteger(needle []byte) (int, bool) {
	if v.kind != compactStreamPrefixInt || v.count == 0 {
		return 0, false
	}
	parsed, ok := parseCompactPrefixInt(needle)
	if !ok {
		return 0, false
	}
	prefix, _ := v.dictionaryEntry(0)
	suffix, _ := v.dictionaryEntry(1)
	if !bytes.Equal(parsed.prefix, prefix) || !bytes.Equal(parsed.suffix, suffix) ||
		v.data[0]&1 != 0 && parsed.width != int(v.data[1]) ||
		v.data[0]&1 == 0 && !parsed.canonical {
		return 0, false
	}
	if v.data[0]&2 != 0 {
		first := int64(binary.LittleEndian.Uint64(v.data[2:]))
		delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
		value := int64(parsed.value)
		if delta == 0 {
			return 0, value == first
		}
		difference := value - first
		if difference%delta != 0 {
			return 0, false
		}
		row := difference / delta
		return int(row), row >= 0 && row < int64(v.count)
	}
	// Rows are in byte order. Binary-search the absolute restart heads, then
	// decode one block in row order, as findRestartKey does for the other
	// restart codecs. Admission guarantees the affixes hold no digit and every
	// value is nonnegative and fits its width, so a fixed-width stream orders
	// numerically and a variable-width one by canonical spelling.
	order := compactPrefixIntOrder{
		want: parsed.value, digits: parsed.width,
		spelled:     v.data[0]&1 == 0,
		suffixBelow: len(suffix) == 0 || suffix[0] < '0',
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	if len(v.data) < 2+4*blocks {
		return 0, false
	}
	loBlock, hiBlock := 0, blocks
	for loBlock < hiBlock {
		mid := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(v.data[2+mid*4:]))
		if cursor < 0 || len(v.data)-cursor < 8 {
			return 0, false
		}
		cmp := order.compare(binary.LittleEndian.Uint64(v.data[cursor:]))
		if cmp == 0 {
			return mid * compactStreamRestart, true
		}
		if cmp < 0 {
			loBlock = mid + 1
		} else {
			hiBlock = mid
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	block := loBlock - 1
	rowStart := block * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.count)
	cursor := int(binary.LittleEndian.Uint32(v.data[2+block*4:]))
	value := binary.LittleEndian.Uint64(v.data[cursor:])
	cursor += 8
	if v.data[0]&4 != 0 {
		if cursor >= len(v.data) {
			return 0, false
		}
		width := int(v.data[cursor])
		deltas := v.data[cursor+1:]
		if width > 64 || len(deltas)*8 < (rowEnd-rowStart-1)*width {
			return 0, false
		}
		for row := rowStart + 1; row < rowEnd; row++ {
			u := compactReadBits(deltas, (row-rowStart-1)*width, width)
			value += uint64(int64(u>>1) ^ -int64(u&1))
			cmp := order.compare(value)
			if cmp == 0 {
				return row, true
			}
			if cmp > 0 {
				return 0, false
			}
		}
		return 0, false
	}
	for row := rowStart + 1; row < rowEnd; row++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok {
			return 0, false
		}
		cursor += n
		value += uint64(int64(u>>1) ^ -int64(u&1))
		cmp := order.compare(value)
		if cmp == 0 {
			return row, true
		}
		if cmp > 0 {
			return 0, false
		}
	}
	return 0, false
}

// compactPow10 holds every power of ten a uint64 can represent.
var compactPow10 = [20]uint64{
	1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

// compactDecimalDigits is the length of value's canonical decimal spelling.
func compactDecimalDigits(value uint64) int {
	// bits*1233>>12 is floor(log10(2^bits)): the answer or one below it.
	// value|1 spells zero with one digit like one; it changes no other
	// answer because every power of ten from 10 up is even.
	guess := bits.Len64(value|1) * 1233 >> 12
	if value|1 < compactPow10[guess] {
		return guess
	}
	return guess + 1
}

// compactPrefixIntOrder compares stored values of one prefix-integer stream
// with a needle's value, as the byte order of the spelled keys would. All
// keys share the prefix and the suffix, and neither holds a digit.
type compactPrefixIntOrder struct {
	want   uint64
	digits int
	// spelled selects canonical-spelling order (a variable-width stream);
	// otherwise every row has one zero-padded width and orders numerically.
	spelled bool
	// suffixBelow reports that the byte after a shorter digit run sorts
	// below any digit: the suffix is empty or starts below '0'.
	suffixBelow bool
}

// compare returns -1, 0 or +1 as the key spelling value sorts before, equal
// to or after the needle. Equal digit counts compare numerically. Otherwise
// the shorter run compares with the longer one's leading digits; on a tie the
// shorter key's next byte is the suffix's first byte (or its end) against a
// digit of the longer key, so "13" sorts before "2" and "1" before "10".
func (o compactPrefixIntOrder) compare(value uint64) int {
	if !o.spelled {
		return compactCompareUint(value, o.want)
	}
	digits := compactDecimalDigits(value)
	switch {
	case digits == o.digits:
		return compactCompareUint(value, o.want)
	case digits < o.digits:
		if cmp := compactCompareUint(value, o.want/compactPow10[o.digits-digits]); cmp != 0 {
			return cmp
		}
		if o.suffixBelow {
			return -1
		}
		return 1
	default:
		if cmp := compactCompareUint(value/compactPow10[digits-o.digits], o.want); cmp != 0 {
			return cmp
		}
		if o.suffixBelow {
			return 1
		}
		return -1
	}
}

func compactCompareUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// prefixIntAffixesValid enforces the writer's grammar for the shared prefix
// and suffix: the integer is the key's only digit run, so neither affix holds
// a digit. Point lookup parses a needle the same way and relies on it.
func (v compactStreamView) prefixIntAffixesValid() bool {
	if len(v.dictDir) != 4 {
		return false
	}
	for id := range 2 {
		affix, ok := v.dictionaryEntry(id)
		if !ok {
			return false
		}
		for _, b := range affix {
			if b >= '0' && b <= '9' {
				return false
			}
		}
	}
	return true
}

// prefixIntValueValid reports whether a decoded value has a key spelling the
// writer could have produced: nonnegative, and at most the declared digits of
// a fixed-width stream. A variable-width value is spelled canonically, so
// nonnegative is its whole condition.
func (v compactStreamView) prefixIntValueValid(value int64) bool {
	return value >= 0 &&
		(v.data[0]&1 == 0 || compactDecimalDigits(uint64(value)) <= int(v.data[1]))
}

// prefixIntLinearValuesValid admits a linear descriptor whose every row is a
// valid value. The rows are monotone, so the endpoints bound them all.
func (v compactStreamView) prefixIntLinearValuesValid() bool {
	if v.count == 0 {
		return true
	}
	first := int64(binary.LittleEndian.Uint64(v.data[2:]))
	if !v.prefixIntValueValid(first) {
		return false
	}
	if v.count == 1 {
		return true
	}
	step := int64(binary.LittleEndian.Uint64(v.data[10:]))
	steps := int64(v.count - 1)
	if step > 0 && step > (math.MaxInt64-first)/steps ||
		step < 0 && (step == math.MinInt64 || -step > first/steps) {
		return false
	}
	return v.prefixIntValueValid(first + step*steps)
}

// prefixIntValuesValid decodes every row of an already bounds-checked
// restart stream, packed or varint, and admits each value.
func (v compactStreamView) prefixIntValuesValid() bool {
	packed := v.data[0]&4 != 0
	for blockFirst := 0; blockFirst < v.count; blockFirst += compactStreamRestart {
		last := min(blockFirst+compactStreamRestart, v.count)
		cursor := int(binary.LittleEndian.Uint32(v.data[2+blockFirst/compactStreamRestart*4:]))
		value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		cursor += 8
		if !v.prefixIntValueValid(value) {
			return false
		}
		width := 0
		if packed {
			width = int(v.data[cursor])
			cursor++
		}
		for row := blockFirst + 1; row < last; row++ {
			var u uint64
			if packed {
				u = compactReadBits(v.data[cursor:], (row-blockFirst-1)*width, width)
			} else {
				var n int
				u, n, _ = readCompactUvarint(v.data[cursor:])
				cursor += n
			}
			value += int64(u>>1) ^ -int64(u&1)
			if !v.prefixIntValueValid(value) {
				return false
			}
		}
	}
	return true
}

func (v compactStreamView) restartInteger(row, prefix int) (int64, bool) {
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	if len(v.data)-cursor < 8 {
		return 0, false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	cursor += 8
	for at := block * compactStreamRestart; at < row; at++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok {
			return 0, false
		}
		cursor += n
		value += int64(u>>1) ^ -int64(u&1)
	}
	return value, true
}

func (v compactStreamView) packedDeltaInteger(row int) (int64, bool) {
	if v.kind != compactStreamDeltaPack || row < 0 || row >= v.count {
		return 0, false
	}
	return v.packedDeltaIntegerAt(row, 0)
}

func (v compactStreamView) packedDeltaIntegerAt(row, prefix int) (int64, bool) {
	if row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	width := int(v.data[cursor+8])
	steps := row - block*compactStreamRestart
	if steps == 0 || width == 0 {
		return value, true
	}
	return decodePackedDeltaSteps(value, v.data[cursor+9:], width, steps), true
}

// prefixIntegerArithmeticDomain admits the exact linear PrefixInt descriptor
// whose rows can be evaluated as nonnegative signed integers. It deliberately
// does not inspect dictionary affixes or fixed-width padding: spelling
// equality has already checked those, while numeric equality applies stricter
// bare/no-padding admission below. PrefixInt admission already refuses a
// descriptor with a row outside this domain; the check is repeated here so the
// arithmetic lanes stay safe on a view that skipped admission.
func (v compactStreamView) prefixIntegerArithmeticDomain() (first, step int64, supported bool) {
	if v.kind != compactStreamPrefixInt || v.count < 0 || len(v.data) != 18 ||
		(v.data[0] != 2 && v.data[0] != 3) ||
		v.data[0] == 3 && v.data[1] == 0 {
		return 0, 0, false
	}
	const maxInt64Value = uint64(1<<63 - 1)
	firstBits := binary.LittleEndian.Uint64(v.data[2:])
	if firstBits > maxInt64Value {
		return 0, 0, false
	}
	first = int64(firstBits)
	step = int64(binary.LittleEndian.Uint64(v.data[10:]))
	if v.count > 1 {
		steps := uint64(v.count - 1)
		if step > 0 {
			if uint64(step) > (maxInt64Value-uint64(first))/steps {
				return 0, 0, false
			}
		} else if step < 0 {
			if step == -1<<63 || uint64(-step) > uint64(first)/steps {
				return 0, 0, false
			}
		}
	}
	if v.data[0] == 3 {
		width := int(v.data[1])
		if width <= 0 || width > 19 {
			return 0, 0, false
		}
	}
	return first, step, true
}

// barePrefixIntegerArithmetic adds the numeric lane's stricter admission to
// the shared arithmetic-domain proof: both dictionary entries must be empty,
// and fixed-width endpoints must already have their declared canonical width.
// Monotonicity then proves that no row relies on zero padding.
func (v compactStreamView) barePrefixIntegerArithmetic() (first, step int64, supported bool) {
	if v.kind != compactStreamPrefixInt || v.dictCount != 2 || len(v.dictDir) != 4 {
		return 0, 0, false
	}
	prefix, prefixOK := v.dictionaryEntry(0)
	suffix, suffixOK := v.dictionaryEntry(1)
	if !prefixOK || !suffixOK || len(prefix) != 0 || len(suffix) != 0 {
		return 0, 0, false
	}
	first, step, supported = v.prefixIntegerArithmeticDomain()
	if !supported {
		return 0, 0, false
	}
	if v.data[0] == 3 && v.count > 0 {
		width := int(v.data[1])
		last := first
		if v.count > 1 {
			last += step * int64(v.count-1)
		}
		if canonicalIntRenderedLen(first) != width ||
			canonicalIntRenderedLen(last) != width {
			return 0, 0, false
		}
	}
	return first, step, true
}
