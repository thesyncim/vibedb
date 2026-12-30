package storeio

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

var (
	compactJSONNull  = []byte("null")
	compactJSONTrue  = []byte("true")
	compactJSONFalse = []byte("false")
)

// singleShapeRaw reads shape 0's row count, raw template bytes, holes count,
// and stream slice via shapeEntry(0).
func (v *CompactPrimaryStripeView) singleShapeRaw() (entryRows, holes int, template, streamRaw []byte, ok bool) {
	entry, ok := v.shapeEntry(0)
	if !ok {
		return 0, 0, nil, nil, false
	}
	return entry.rows, entry.template.holes, entry.template.raw, entry.streamRaw, true
}

func staticOrResultPointValue(static []byte, mem maskProjectMember, results []CompactPointValue) (CompactPointValue, bool) {
	if mem.HoleEnd != mem.HoleStart {
		return results[mem.HoleStart], true
	}
	raw := static[mem.ValStart:mem.ValEnd]
	if val, ok := parseCompactPointRaw(raw); ok {
		return val, true
	}
	if len(raw) == 0 {
		return CompactPointValue{}, false
	}
	return CompactPointValue{Kind: CompactPointRaw, Raw: raw}, true
}

func decodeCompactPointCellVCC1(stream *compactStreamView, hole, row int, vccRefs *[vccMaxRefHoles]compactStreamView, sc *CompactPointScratch) (CompactPointValue, bool) {
	return decodeVCC1PointCell(*stream, hole, row, row, vccRefs, &sc.valueBuf, sc.KeepRaw)
}

func decodeCompactPointStreamRawInto(src []byte, dictCount, dirEnd, dataStart, row int, dict *TableDict, sc *CompactPointScratch, out *CompactPointValue) bool {
	kind := src[0]
	width := src[1]
	count := int(binary.LittleEndian.Uint32(src[4:]))
	if row < 0 || row >= count {
		return false
	}
	data := src[dataStart:]
	// Fast direct int64 decode for pure numeric streams without ASCII formatting.
	if decodeCompactPointNumericInto(kind, width, count, data, row, out) {
		return true
	}
	if kind == compactStreamDictionary {
		return decodeCompactPointDictRawInto(src, dictCount, dirEnd, dataStart, data, width, row, sc, out)
	}
	if kind == compactStreamPrefixInt && dictCount == 2 && dirEnd == compactStreamHeader+4 && len(data) == 18 {
		mode := data[0]
		if mode == 2 && dataStart == dirEnd && binary.LittleEndian.Uint32(src[compactStreamHeader:]) == 0 {
			if iv, ok := evalLinearPrefixIntSafe(data, count, row); ok {
				*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
				return true
			}
		} else if mode == 3 && dataStart == dirEnd && binary.LittleEndian.Uint32(src[compactStreamHeader:]) == 0 {
			if first, step, ok := evalLinearPrefixIntFixedBounds(data, count); ok {
				*out = CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(row)*step}
				return true
			}
		} else if mode == 3 && dataStart > dirEnd {
			pEnd := int(binary.LittleEndian.Uint16(src[compactStreamHeader:]))
			sEnd := int(binary.LittleEndian.Uint16(src[compactStreamHeader+2:]))
			if pEnd <= sEnd && sEnd == dataStart-dirEnd {
				prefix, suffix := src[dirEnd:dirEnd+pEnd], src[dirEnd+pEnd:dataStart]
				padWidth := int(data[1])
				if padWidth > 0 && padWidth <= 20 && isPlainJSONStringParts(prefix, nil, suffix) {
					if iv, ok := evalLinearPrefixIntSafe(data, count, row); ok && iv >= 0 {
						if raw, ok := appendPaddedDecimalAffixes(sc, prefix, iv, padWidth, suffix); ok {
							*out = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
							return true
						}
					}
				}
			}
		}
	}
	sv := compactStreamView{
		kind:      kind,
		width:     width,
		count:     int32(count),
		dictCount: int32(dictCount),
		dictDir:   src[compactStreamHeader:dirEnd],
		dictData:  src[dirEnd:dataStart],
		data:      data,
		encoded:   int32(len(src)),
		dict:      dict,
	}
	val, ok := decodeCompactPointCell(&sv, row, sc)
	if !ok {
		return false
	}
	*out = val
	return true
}

func decodeCompactPointNumericInto(kind, width uint8, count int, data []byte, row int, out *CompactPointValue) bool {
	switch kind {
	case compactStreamFOR:
		if len(data) < 8 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(data))
		*out = CompactPointValue{Kind: CompactPointInt64, IntVal: base + int64(compactReadBits(data[8:], row*int(width), int(width)))}
		return true
	case compactStreamDeltaPack:
		if iv, ok := packedDeltaIntegerFast(compactStreamView{kind: kind, width: width, count: int32(count), data: data}, row); ok {
			*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
			return true
		}
	case compactStreamDelta:
		sv := compactStreamView{kind: kind, width: width, count: int32(count), data: data}
		if iv, ok := sv.restartInteger(row, 0); ok {
			*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
			return true
		}
	}
	return false
}

func decodeCompactPointDictRawInto(src []byte, dictCount, dirEnd, dataStart int, data []byte, width uint8, row int, sc *CompactPointScratch, out *CompactPointValue) bool {
	id := int(compactReadBits(data, row*int(width), int(width)))
	if id < 0 || id >= dictCount {
		return false
	}
	dictDir := src[compactStreamHeader:dirEnd]
	dStart := uint32(0)
	if id != 0 {
		dStart = uint32(binary.LittleEndian.Uint16(dictDir[(id-1)*2:]))
	}
	dEnd := uint32(binary.LittleEndian.Uint16(dictDir[id*2:]))
	if dEnd < dStart || dEnd > uint32(dataStart-dirEnd) {
		return false
	}
	raw := src[dirEnd+int(dStart) : dirEnd+int(dEnd)]
	switch len(raw) {
	case 1:
		if c := raw[0]; c >= '0' && c <= '9' {
			*out = CompactPointValue{Kind: CompactPointInt64, IntVal: int64(c - '0')}
			return true
		}
	case 4:
		if string(raw) == "null" {
			*out = CompactPointValue{Kind: CompactPointNull, Raw: compactJSONNull}
			return true
		}
		if string(raw) == "true" {
			*out = CompactPointValue{Kind: CompactPointBool, BoolVal: true, Raw: compactJSONTrue}
			return true
		}
	case 5:
		if string(raw) == "false" {
			*out = CompactPointValue{Kind: CompactPointBool, BoolVal: false, Raw: compactJSONFalse}
			return true
		}
	}
	val, ok := parseCompactPointScalar(raw, sc.KeepRaw)
	if !ok {
		return false
	}
	*out = copyCompactPointValBytes(val, raw, &sc.valueBuf)
	return true
}

func appendPaddedDecimalAffixes(sc *CompactPointScratch, prefix []byte, iv int64, padWidth int, suffix []byte) ([]byte, bool) {
	start := len(sc.valueBuf)
	total := len(prefix) + padWidth + len(suffix)
	if cap(sc.valueBuf)-start < total {
		sc.valueBuf = slices.Grow(sc.valueBuf, total)
	}
	buf := sc.valueBuf[:start+total]
	copy(buf[start:], prefix)
	u := uint64(iv)
	floor := start + len(prefix)
	pos := floor + padWidth
	for pos-floor >= 2 {
		pair := u % 100
		u /= 100
		pos -= 2
		buf[pos] = canonicalDecimalPairs[pair*2]
		buf[pos+1] = canonicalDecimalPairs[pair*2+1]
	}
	if pos > floor {
		buf[floor] = byte('0' + u%10)
		u /= 10
	}
	if u != 0 {
		return nil, false
	}
	copy(buf[floor+padWidth:], suffix)
	sc.valueBuf = buf
	return buf[start:], true
}

func evalLinearPrefixIntFixedBounds(data []byte, count int) (first, step int64, ok bool) {
	padWidth := int(data[1])
	if padWidth <= 0 || padWidth > 19 {
		return 0, 0, false
	}
	first, step, ok = evalLinearPrefixIntBounds(data, count)
	if !ok {
		return 0, 0, false
	}
	if count > 0 {
		last := first
		if count > 1 {
			last += step * int64(count-1)
		}
		if canonicalIntRenderedLen(first) != padWidth || canonicalIntRenderedLen(last) != padWidth {
			return 0, 0, false
		}
	}
	return first, step, true
}

func evalLinearPrefixIntBounds(data []byte, count int) (first, step int64, ok bool) {
	firstBits := binary.LittleEndian.Uint64(data[2:])
	if firstBits > math.MaxInt64 {
		return 0, 0, false
	}
	first = int64(firstBits)
	step = int64(binary.LittleEndian.Uint64(data[10:]))
	if count > 1 {
		steps := uint64(count - 1)
		if step > 0 {
			hi, lo := bits.Mul64(uint64(step), steps)
			if hi != 0 || lo > math.MaxInt64-uint64(first) {
				return 0, 0, false
			}
		} else if step < 0 {
			if step == math.MinInt64 {
				return 0, 0, false
			}
			hi, lo := bits.Mul64(uint64(-step), steps)
			if hi != 0 || lo > uint64(first) {
				return 0, 0, false
			}
		}
	}
	return first, step, true
}

func evalLinearPrefixIntSafe(data []byte, count, row int) (int64, bool) {
	first, step, ok := evalLinearPrefixIntBounds(data, count)
	if !ok {
		return 0, false
	}
	return first + int64(row)*step, true
}

func decodeCompactPointCell(stream *compactStreamView, row int, sc *CompactPointScratch) (CompactPointValue, bool) {
	// Fast direct int64 decode for pure numeric streams without ASCII formatting.
	var val CompactPointValue
	if decodeCompactPointNumericInto(stream.kind, stream.width, int(stream.count), stream.data, row, &val) {
		return val, true
	}
	switch stream.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack:
		return CompactPointValue{}, false
	case compactStreamRankAffine:
		if stream.rankAffineIsNumber() {
			if iv, ok := stream.rankAffineInteger(row); ok {
				return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
			}
			return CompactPointValue{}, false
		}
	case compactStreamPrefixInt:
		if first, step, ok := barePrefixIntegerArithmeticFast(stream); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(row)*step}, true
		}
	}

	start := len(sc.valueBuf)
	out, ok := stream.appendValue(sc.valueBuf, row)
	if !ok {
		return CompactPointValue{}, false
	}
	sc.valueBuf = out
	return parseCompactPointScalar(out[start:], sc.KeepRaw)
}

// barePrefixIntegerArithmeticFast validates bare linear PrefixInt descriptors
// using bits.Mul64 instead of 64-bit integer division.
func barePrefixIntegerArithmeticFast(v *compactStreamView) (first, step int64, supported bool) {
	if v.kind != compactStreamPrefixInt || v.count < 0 || v.dictCount != 2 || len(v.dictDir) != 4 ||
		binary.LittleEndian.Uint32(v.dictDir) != 0 || len(v.data) != 18 {
		return 0, 0, false
	}
	switch v.data[0] {
	case 2:
		return evalLinearPrefixIntBounds(v.data, int(v.count))
	case 3:
		return evalLinearPrefixIntFixedBounds(v.data, int(v.count))
	default:
		return 0, 0, false
	}
}

// parseCompactPointScalar is parseCompactPointRaw, which may keep what that
// declines as it is.
func parseCompactPointScalar(raw []byte, keepRaw bool) (CompactPointValue, bool) {
	v, ok := parseCompactPointRaw(raw)
	if !ok && keepRaw && len(raw) != 0 {
		return CompactPointValue{Kind: CompactPointRaw, Raw: raw}, true
	}
	return v, ok
}

func parseCompactPointRaw(raw []byte) (CompactPointValue, bool) {
	if len(raw) == 0 {
		return CompactPointValue{}, false
	}
	switch raw[0] {
	case '"':
		// Reject escaped strings cleanly so full JSON decoder handles unescaping.
		if len(raw) < 2 || raw[len(raw)-1] != '"' {
			return CompactPointValue{}, false
		}
		inner := raw[1 : len(raw)-1]
		i := 0
		for ; i+8 <= len(inner); i += 8 {
			w := binary.LittleEndian.Uint64(inner[i : i+8])
			xq := w ^ 0x2222222222222222
			xb := w ^ 0x5c5c5c5c5c5c5c5c
			bad := (((w - 0x2020202020202020) &^ w) |
				((xq - 0x0101010101010101) &^ xq) |
				((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
			if bad != 0 {
				return CompactPointValue{}, false
			}
		}
		for ; i < len(inner); i++ {
			c := inner[i]
			if c == '\\' || c < 0x20 || c == '"' {
				return CompactPointValue{}, false
			}
		}
		return CompactPointValue{Kind: CompactPointString, Text: inner, Raw: raw}, true
	case 't':
		if len(raw) == 4 && raw[1] == 'r' && raw[2] == 'u' && raw[3] == 'e' {
			return CompactPointValue{Kind: CompactPointBool, BoolVal: true, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case 'f':
		if len(raw) == 5 && raw[1] == 'a' && raw[2] == 'l' && raw[3] == 's' && raw[4] == 'e' {
			return CompactPointValue{Kind: CompactPointBool, BoolVal: false, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case 'n':
		if len(raw) == 4 && raw[1] == 'u' && raw[2] == 'l' && raw[3] == 'l' {
			return CompactPointValue{Kind: CompactPointNull, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		v, ok := unifiedCanonicalInt64Value(raw)
		if !ok {
			return CompactPointValue{}, false
		}
		return CompactPointValue{Kind: CompactPointInt64, IntVal: v, Raw: raw}, true
	default:
		return CompactPointValue{}, false
	}
}

// packedDeltaIntegerFast decodes a single compactStreamDeltaPack row using a
// rolling 64-bit little-endian word loader instead of per-row compactReadBits.
func packedDeltaIntegerFast(v compactStreamView, row int) (int64, bool) {
	if v.kind != compactStreamDeltaPack {
		return 0, false
	}
	val, _, _, _, _, ok := v.packedDeltaIntegerSeq(0, row, false, 0, 0, 0, 0)
	return val, ok
}
