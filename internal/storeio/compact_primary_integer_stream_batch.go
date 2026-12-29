package storeio

import "encoding/binary"

type integerStreamFastKind uint8

const (
	intFastGeneric integerStreamFastKind = iota
	intFastZero
	intFastRankAffine
	intFastFOR
	intFastDict
	intFastDelta
	intFastDeltaPack
)

// integerStreamFastDecoder is stack-allocated for single-shape compact leaves
// (the common table layout), keeping IntegerGroupShapeWorkspace small while
// pre-decoding dictionary spellings once per leaf and unpacking packed bit
// widths in 32-row SIMD/reservoir batches.
type integerStreamFastDecoder struct {
	kind      integerStreamFastKind
	width     uint8
	base      int64
	step      int64
	data      []byte
	stream    compactStreamView
	dictCount int
	dict      [256]int64
	// Sequential cursor state for compactStreamDelta / compactStreamDeltaPack
	// (restart block size is 64 = two 32-row batches).
	deltaRow    int
	deltaCursor int
	deltaValue  int64
	deltaPacked []byte
	deltaWidth  int
	deltaBlock  int
}

func prepareIntegerStreamFast(v compactStreamView, dec *integerStreamFastDecoder) bool {
	dec.stream = v
	if v.kind == compactStreamPrefixInt {
		if first, step, ok := v.barePrefixIntegerArithmetic(); ok {
			dec.kind, dec.base, dec.step = intFastRankAffine, first, step
			return true
		}
	}
	if v.kind == compactStreamRankAffine {
		if !v.rankAffineIsNumber() {
			return false
		}
		dec.kind = intFastRankAffine
		dec.base = int64(binary.LittleEndian.Uint64(v.data[2:]))
		dec.step = int64(binary.LittleEndian.Uint64(v.data[10:]))
		return true
	}
	if v.count < 0 {
		return false
	}
	if v.count == 0 {
		dec.kind = intFastZero
		return true
	}
	switch v.kind {
	case compactStreamFOR:
		if !v.validIntegerFORData() || v.width == 64 || v.dictCount != 0 ||
			len(v.dictDir) != 0 || len(v.dictData) != 0 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(v.data))
		if v.width > 0 {
			maxDelta := (uint64(1) << v.width) - 1
			const maxInt64Value = uint64(1<<63 - 1)
			if base >= 0 && maxDelta > maxInt64Value-uint64(base) {
				return false
			}
		}
		dec.kind = intFastFOR
		dec.width = v.width
		dec.base = base
		dec.data = v.data[8:]
		return true
	case compactStreamDictionary:
		if v.dictCount <= 0 || !compactPackedMaxBelow(v.data, v.count, int(v.width), v.dictCount) {
			return false
		}
		if v.dictCount <= len(dec.dict) {
			allExact := true
			for id := range v.dictCount {
				raw, ok := v.dictionaryEntry(id)
				if !ok {
					return false
				}
				val, ok := unifiedCanonicalInt64Value(raw)
				if !ok {
					allExact = false
					break
				}
				dec.dict[id] = val
			}
			if allExact {
				dec.kind = intFastDict
				dec.width = v.width
				dec.data = v.data
				dec.dictCount = v.dictCount
				return true
			}
			if !unifiedCompactIntegerStreamExactSlow(v) {
				return false
			}
			dec.kind = intFastGeneric
			return true
		}
		for id := range v.dictCount {
			raw, ok := v.dictionaryEntry(id)
			if !ok {
				return false
			}
			if _, ok := unifiedCanonicalInt64Value(raw); !ok {
				if !unifiedCompactIntegerStreamExactSlow(v) {
					return false
				}
				dec.kind = intFastGeneric
				return true
			}
		}
		dec.kind = intFastGeneric
		return true
	case compactStreamDelta:
		if !unifiedCompactIntegerStreamExactDelta(v) {
			return false
		}
		dec.kind = intFastDelta
		dec.data = v.data
		dec.deltaRow = -1
		return true
	case compactStreamDeltaPack:
		if !unifiedCompactIntegerStreamExactDeltaPack(v) {
			return false
		}
		dec.kind = intFastDeltaPack
		dec.data = v.data
		dec.deltaRow = -1
		return true
	default:
		if !unifiedCompactIntegerStreamExact(v) {
			return false
		}
		dec.kind = intFastGeneric
		return true
	}
}

func unpackReservoir(dst *[32]int64, base int64, dict *[256]int64, data []byte, cursor, w, n int) {
	mask := uint64(1)<<uint(w) - 1
	var reservoir uint64
	available := 0
	for i := range n {
		for available < w {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		code := reservoir & mask
		if dict != nil {
			dst[i] = dict[code]
		} else {
			dst[i] = base + int64(code)
		}
		reservoir >>= uint(w)
		available -= w
	}
}

func unpack7x32(dst *[32]int64, base int64, dict *[256]int64, data []byte, byteOff int) {
	var u0, u1 [16]uint16
	compactUnpackPacked7x16SIMD(&u0, (*[16]uint8)(data[byteOff:]))
	compactUnpackPacked7x16SIMD(&u1, (*[16]uint8)(data[byteOff+14:]))
	for i := range 16 {
		if dict != nil {
			dst[i] = dict[u0[i]]
			dst[16+i] = dict[u1[i]]
		} else {
			dst[i] = base + int64(u0[i])
			dst[16+i] = base + int64(u1[i])
		}
	}
}

// decodeBatch fills dst[:n] for rows [row, row+n). row must be a multiple of
// 32 (guaranteeing byte alignment for every packed bit width) and 1 <= n <= 32.
func (d *integerStreamFastDecoder) decodeBatch(row, n int, dst *[32]int64) bool {
	switch d.kind {
	case intFastZero:
		return n == 0
	case intFastRankAffine:
		val := d.base + d.step*int64(row)
		for i := range n {
			dst[i] = val
			val += d.step
		}
		return true
	case intFastDict:
		dict := &d.dict
		w := int(d.width)
		switch w {
		case 0:
			for i := range n {
				dst[i] = dict[0]
			}
		case 1:
			src := d.data[row>>3:]
			for i := range n {
				dst[i] = dict[(src[i>>3]>>uint(i&7))&1]
			}
		case 2:
			src := d.data[row>>2:]
			for i := range n {
				dst[i] = dict[(src[i>>2]>>uint((i&3)*2))&3]
			}
		case 4:
			if n == 32 {
				var codes [32]uint8
				compactUnpackPacked4x32SIMD(&codes, (*[16]uint8)(d.data[row>>1:]))
				for i := range 32 {
					dst[i] = dict[codes[i]]
				}
				return true
			}
			src := d.data[row>>1:]
			for i := range n {
				b := src[i>>1]
				if i&1 != 0 {
					b >>= 4
				}
				dst[i] = dict[b&0x0f]
			}
		case 7:
			byteOff := (row >> 3) * 7
			if n == 32 && byteOff+30 <= len(d.data) {
				unpack7x32(dst, 0, dict, d.data, byteOff)
				return true
			}
			unpackReservoir(dst, 0, dict, d.data, byteOff, 7, n)
		case 8:
			src := d.data[row : row+n]
			for i, b := range src {
				dst[i] = dict[b]
			}
		default:
			unpackReservoir(dst, 0, dict, d.data, (row*w)>>3, w, n)
		}
		return true
	case intFastFOR:
		base := d.base
		w := int(d.width)
		switch w {
		case 0:
			for i := range n {
				dst[i] = base
			}
		case 4:
			if n == 32 {
				compactUnpackFOR4x32SIMD(dst, (*[16]uint8)(d.data[row>>1:]), base)
				return true
			}
			src := d.data[row>>1:]
			for i := range n {
				b := src[i>>1]
				if i&1 != 0 {
					b >>= 4
				}
				dst[i] = base + int64(b&0x0f)
			}
		case 7:
			byteOff := (row >> 3) * 7
			if n == 32 && byteOff+30 <= len(d.data) {
				unpack7x32(dst, base, nil, d.data, byteOff)
				return true
			}
			unpackReservoir(dst, base, nil, d.data, byteOff, 7, n)
		case 8:
			if n == 32 {
				compactUnpackFOR8x32SIMD(dst, (*[32]uint8)(d.data[row:row+32]), base)
				return true
			}
			for i, b := range d.data[row : row+n] {
				dst[i] = base + int64(b)
			}
		case 10:
			byteOff := (row >> 2) * 5
			if n == 32 {
				compactUnpackFOR10x32SIMD(dst, (*[40]uint8)(d.data[byteOff:]), base)
				return true
			}
			unpackReservoir(dst, base, nil, d.data, byteOff, 10, n)
		case 16:
			if n == 32 {
				compactUnpackFOR16x32SIMD(dst, (*[64]uint8)(d.data[row*2:(row+32)*2]), base)
				return true
			}
			src := d.data[row*2 : (row+n)*2]
			for i := range n {
				dst[i] = base + int64(binary.LittleEndian.Uint16(src[i*2:]))
			}
		case 32:
			src := d.data[row*4 : (row+n)*4]
			for i := range n {
				dst[i] = base + int64(binary.LittleEndian.Uint32(src[i*4:]))
			}
		default:
			if w <= 56 {
				unpackReservoir(dst, base, nil, d.data, (row*w)>>3, w, n)
				return true
			}
			for i := range n {
				dst[i] = base + int64(compactReadBits(d.data, (row+i)*w, w))
			}
		}
		return true
	case intFastDelta:
		// compactStreamRestart == 64, and row is a multiple of 32.
		// Even batches (row&63 == 0) begin at a restart block header;
		// odd batches (row&63 == 32) continue directly from d.deltaCursor.
		cursor, value, i := d.deltaCursor, d.deltaValue, 0
		if row&63 == 0 || d.deltaRow != row {
			block := row / compactStreamRestart
			cursor = int(binary.LittleEndian.Uint32(d.data[block*4:]))
			value = int64(binary.LittleEndian.Uint64(d.data[cursor:]))
			cursor += 8
			for at := block * compactStreamRestart; at < row; at++ {
				u, k, ok := readCompactUvarint(d.data[cursor:])
				if !ok || k <= 0 {
					return false
				}
				cursor += k
				value += int64(u>>1) ^ -int64(u&1)
			}
			dst[0] = value
			i = 1
		}
		for ; i < n; i++ {
			u, k, ok := readCompactUvarint(d.data[cursor:])
			if !ok || k <= 0 {
				return false
			}
			cursor += k
			value += int64(u>>1) ^ -int64(u&1)
			dst[i] = value
		}
		d.deltaRow = row + n
		d.deltaCursor = cursor
		d.deltaValue = value
		return true
	case intFastDeltaPack:
		i := 0
		if row&63 == 0 || d.deltaRow != row {
			block := row / compactStreamRestart
			cursor := int(binary.LittleEndian.Uint32(d.data[block*4:]))
			value := int64(binary.LittleEndian.Uint64(d.data[cursor:]))
			width := int(d.data[cursor+8])
			packed := d.data[cursor+9:]
			start := block * compactStreamRestart
			for at := start; at < row; at++ {
				u := compactReadBits(packed, (at-start)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
			}
			dst[0] = value
			d.deltaValue = value
			d.deltaPacked = packed
			d.deltaWidth = width
			d.deltaBlock = start
			i = 1
		}
		value, packed, width, start := d.deltaValue, d.deltaPacked, d.deltaWidth, d.deltaBlock
		for ; i < n; i++ {
			u := compactReadBits(packed, (row+i-start-1)*width, width)
			value += int64(u>>1) ^ -int64(u&1)
			dst[i] = value
		}
		d.deltaRow = row + n
		d.deltaValue = value
		return true
	default:
		for i := range n {
			val, ok := unifiedCompactIntegerValue(d.stream, row+i)
			if !ok {
				return false
			}
			dst[i] = val
		}
		return true
	}
}
