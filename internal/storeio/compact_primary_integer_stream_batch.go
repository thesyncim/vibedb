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

// decodeBatch fills dst[:n] for rows [row, row+n). row must be a multiple of
// 32 (guaranteeing byte alignment for every packed bit width) and 1 <= n <= 32.
func (d *integerStreamFastDecoder) decodeBatch(row, n int, dst *[32]int64) bool {
	switch d.kind {
	case intFastZero:
		return n == 0
	case intFastRankAffine:
		val := d.base + d.step*int64(row)
		step := d.step
		for i := range n {
			dst[i] = val
			val += step
		}
		return true
	case intFastDict:
		dict := &d.dict
		w := int(d.width)
		switch w {
		case 0:
			val := dict[0]
			for i := range n {
				dst[i] = val
			}
			return true
		case 1:
			src := d.data[row>>3:]
			full := n >> 3
			d0, d1 := dict[0], dict[1]
			for i := range full {
				b := src[i]
				o := i << 3
				dst[o] = dict[b&1]
				dst[o+1] = dict[(b>>1)&1]
				dst[o+2] = dict[(b>>2)&1]
				dst[o+3] = dict[(b>>3)&1]
				dst[o+4] = dict[(b>>4)&1]
				dst[o+5] = dict[(b>>5)&1]
				dst[o+6] = dict[(b>>6)&1]
				dst[o+7] = dict[(b>>7)&1]
			}
			for i := full << 3; i < n; i++ {
				if (src[i>>3]>>uint(i&7))&1 == 0 {
					dst[i] = d0
				} else {
					dst[i] = d1
				}
			}
			return true
		case 2:
			src := d.data[row>>2:]
			full := n >> 2
			for i := range full {
				b := src[i]
				o := i << 2
				dst[o] = dict[b&3]
				dst[o+1] = dict[(b>>2)&3]
				dst[o+2] = dict[(b>>4)&3]
				dst[o+3] = dict[b>>6]
			}
			for i := full << 2; i < n; i++ {
				dst[i] = dict[(src[i>>2]>>uint((i&3)*2))&3]
			}
			return true
		case 4:
			if n == 32 {
				var codes [32]uint8
				compactUnpackPacked4x32SIMD(&codes, (*[16]uint8)(d.data[row>>1:]))
				for i := 0; i < 32; i += 4 {
					dst[i] = dict[codes[i]]
					dst[i+1] = dict[codes[i+1]]
					dst[i+2] = dict[codes[i+2]]
					dst[i+3] = dict[codes[i+3]]
				}
				return true
			}
			src := d.data[row>>1:]
			pairs := n >> 1
			for i := range pairs {
				b := src[i]
				dst[2*i] = dict[b&0x0f]
				dst[2*i+1] = dict[b>>4]
			}
			if n&1 != 0 {
				dst[n-1] = dict[src[pairs]&0x0f]
			}
			return true
		case 7:
			byteOff := (row >> 3) * 7
			if n == 32 && byteOff+30 <= len(d.data) {
				var u0, u1 [16]uint16
				compactUnpackPacked7x16SIMD(&u0, (*[16]uint8)(d.data[byteOff:]))
				compactUnpackPacked7x16SIMD(&u1, (*[16]uint8)(d.data[byteOff+14:]))
				for i := 0; i < 16; i += 4 {
					dst[i] = dict[u0[i]]
					dst[i+1] = dict[u0[i+1]]
					dst[i+2] = dict[u0[i+2]]
					dst[i+3] = dict[u0[i+3]]
					dst[16+i] = dict[u1[i]]
					dst[17+i] = dict[u1[i+1]]
					dst[18+i] = dict[u1[i+2]]
					dst[19+i] = dict[u1[i+3]]
				}
				return true
			}
			mask := uint64(127)
			var reservoir uint64
			available, cursor := 0, byteOff
			for i := range n {
				for available < 7 {
					reservoir |= uint64(d.data[cursor]) << uint(available)
					cursor++
					available += 8
				}
				dst[i] = dict[reservoir&mask]
				reservoir >>= 7
				available -= 7
			}
			return true
		case 8:
			src := d.data[row : row+n]
			i := 0
			for ; i+4 <= n; i += 4 {
				dst[i] = dict[src[i]]
				dst[i+1] = dict[src[i+1]]
				dst[i+2] = dict[src[i+2]]
				dst[i+3] = dict[src[i+3]]
			}
			for ; i < n; i++ {
				dst[i] = dict[src[i]]
			}
			return true
		default:
			mask := uint64(1)<<uint(w) - 1
			var reservoir uint64
			available, cursor := 0, (row*w)>>3
			for i := range n {
				for available < w {
					reservoir |= uint64(d.data[cursor]) << uint(available)
					cursor++
					available += 8
				}
				dst[i] = dict[reservoir&mask]
				reservoir >>= uint(w)
				available -= w
			}
			return true
		}
	case intFastFOR:
		base := d.base
		w := int(d.width)
		switch w {
		case 0:
			for i := range n {
				dst[i] = base
			}
			return true
		case 4:
			if n == 32 {
				compactUnpackFOR4x32SIMD(dst, (*[16]uint8)(d.data[row>>1:]), base)
				return true
			}
			src := d.data[row>>1:]
			pairs := n >> 1
			for i := range pairs {
				b := src[i]
				dst[2*i] = base + int64(b&0x0f)
				dst[2*i+1] = base + int64(b>>4)
			}
			if n&1 != 0 {
				dst[n-1] = base + int64(src[pairs]&0x0f)
			}
			return true
		case 7:
			byteOff := (row >> 3) * 7
			if n == 32 && byteOff+30 <= len(d.data) {
				var u0, u1 [16]uint16
				compactUnpackPacked7x16SIMD(&u0, (*[16]uint8)(d.data[byteOff:]))
				compactUnpackPacked7x16SIMD(&u1, (*[16]uint8)(d.data[byteOff+14:]))
				for i := 0; i < 16; i += 4 {
					dst[i] = base + int64(u0[i])
					dst[i+1] = base + int64(u0[i+1])
					dst[i+2] = base + int64(u0[i+2])
					dst[i+3] = base + int64(u0[i+3])
					dst[16+i] = base + int64(u1[i])
					dst[17+i] = base + int64(u1[i+1])
					dst[18+i] = base + int64(u1[i+2])
					dst[19+i] = base + int64(u1[i+3])
				}
				return true
			}
			var reservoir uint64
			available, cursor := 0, byteOff
			for i := range n {
				for available < 7 {
					reservoir |= uint64(d.data[cursor]) << uint(available)
					cursor++
					available += 8
				}
				dst[i] = base + int64(reservoir&127)
				reservoir >>= 7
				available -= 7
			}
			return true
		case 8:
			if n == 32 {
				compactUnpackFOR8x32SIMD(dst, (*[32]uint8)(d.data[row:row+32]), base)
				return true
			}
			src := d.data[row : row+n]
			i := 0
			for ; i+4 <= n; i += 4 {
				dst[i] = base + int64(src[i])
				dst[i+1] = base + int64(src[i+1])
				dst[i+2] = base + int64(src[i+2])
				dst[i+3] = base + int64(src[i+3])
			}
			for ; i < n; i++ {
				dst[i] = base + int64(src[i])
			}
			return true
		case 10:
			byteOff := (row >> 2) * 5
			if n == 32 {
				compactUnpackFOR10x32SIMD(dst, (*[40]uint8)(d.data[byteOff:]), base)
				return true
			}
			var reservoir uint64
			available, cursor := 0, byteOff
			for i := range n {
				for available < 10 {
					reservoir |= uint64(d.data[cursor]) << uint(available)
					cursor++
					available += 8
				}
				dst[i] = base + int64(reservoir&1023)
				reservoir >>= 10
				available -= 10
			}
			return true
		case 16:
			if n == 32 {
				compactUnpackFOR16x32SIMD(dst, (*[64]uint8)(d.data[row*2:(row+32)*2]), base)
				return true
			}
			src := d.data[row*2 : (row+n)*2]
			i := 0
			for ; i+4 <= n; i += 4 {
				dst[i] = base + int64(binary.LittleEndian.Uint16(src[i*2:]))
				dst[i+1] = base + int64(binary.LittleEndian.Uint16(src[i*2+2:]))
				dst[i+2] = base + int64(binary.LittleEndian.Uint16(src[i*2+4:]))
				dst[i+3] = base + int64(binary.LittleEndian.Uint16(src[i*2+6:]))
			}
			for ; i < n; i++ {
				dst[i] = base + int64(binary.LittleEndian.Uint16(src[i*2:]))
			}
			return true
		case 32:
			src := d.data[row*4 : (row+n)*4]
			i := 0
			for ; i+4 <= n; i += 4 {
				dst[i] = base + int64(binary.LittleEndian.Uint32(src[i*4:]))
				dst[i+1] = base + int64(binary.LittleEndian.Uint32(src[i*4+4:]))
				dst[i+2] = base + int64(binary.LittleEndian.Uint32(src[i*4+8:]))
				dst[i+3] = base + int64(binary.LittleEndian.Uint32(src[i*4+12:]))
			}
			for ; i < n; i++ {
				dst[i] = base + int64(binary.LittleEndian.Uint32(src[i*4:]))
			}
			return true
		default:
			if w <= 56 {
				mask := uint64(1)<<uint(w) - 1
				var reservoir uint64
				available, cursor := 0, (row*w)>>3
				for i := range n {
					for available < w {
						reservoir |= uint64(d.data[cursor]) << uint(available)
						cursor++
						available += 8
					}
					dst[i] = base + int64(reservoir&mask)
					reservoir >>= uint(w)
					available -= w
				}
				return true
			}
			for i := range n {
				dst[i] = base + int64(compactReadBits(d.data, (row+i)*w, w))
			}
			return true
		}
	case intFastDelta:
		// compactStreamRestart == 64, and row is a multiple of 32.
		// Even batches (row&63 == 0) begin at a restart block header;
		// odd batches (row&63 == 32) continue directly from d.deltaCursor.
		if row&63 == 0 || d.deltaRow != row {
			block := row / compactStreamRestart
			cursor := int(binary.LittleEndian.Uint32(d.data[block*4:]))
			value := int64(binary.LittleEndian.Uint64(d.data[cursor:]))
			cursor += 8
			at := block * compactStreamRestart
			for at < row {
				u, k, ok := readCompactUvarint(d.data[cursor:])
				if !ok || k <= 0 {
					return false
				}
				cursor += k
				value += int64(u>>1) ^ -int64(u&1)
				at++
			}
			dst[0] = value
			for i := 1; i < n; i++ {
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
		}
		cursor := d.deltaCursor
		value := d.deltaValue
		for i := range n {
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
		if row&63 == 0 || d.deltaRow != row {
			block := row / compactStreamRestart
			cursor := int(binary.LittleEndian.Uint32(d.data[block*4:]))
			value := int64(binary.LittleEndian.Uint64(d.data[cursor:]))
			width := int(d.data[cursor+8])
			packed := d.data[cursor+9:]
			start := block * compactStreamRestart
			at := start
			for at < row {
				u := compactReadBits(packed, (at-start)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
				at++
			}
			dst[0] = value
			for i := 1; i < n; i++ {
				u := compactReadBits(packed, (row+i-start-1)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
				dst[i] = value
			}
			d.deltaRow = row + n
			d.deltaValue = value
			d.deltaPacked = packed
			d.deltaWidth = width
			d.deltaBlock = start
			return true
		}
		value := d.deltaValue
		packed := d.deltaPacked
		width := d.deltaWidth
		start := d.deltaBlock
		for i := range n {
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
