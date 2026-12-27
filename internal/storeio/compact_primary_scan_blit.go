package storeio

import (
	"encoding/binary"
	"strconv"
)

func scanBlitSmall(dst, src []byte) int {
	n := len(src)
	if n <= 16 {
		if n >= 8 {
			binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src))
			binary.LittleEndian.PutUint64(dst[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
			return n
		}
		if n >= 4 {
			binary.LittleEndian.PutUint32(dst, binary.LittleEndian.Uint32(src))
			binary.LittleEndian.PutUint32(dst[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
			return n
		}
		if n >= 2 {
			binary.LittleEndian.PutUint16(dst, binary.LittleEndian.Uint16(src))
			binary.LittleEndian.PutUint16(dst[n-2:], binary.LittleEndian.Uint16(src[n-2:]))
			return n
		}
		if n == 1 {
			dst[0] = src[0]
		}
		return n
	}
	if n <= 32 {
		*(*[16]byte)(dst) = *(*[16]byte)(src)
		*(*[16]byte)(dst[n-16:]) = *(*[16]byte)(src[n-16:])
		return n
	}
	return scanBlitLarge(dst, src)
}

func scanBlitLarge(dst, src []byte) int {
	n := len(src)
	if n <= 32 {
		return scanCopyFast(dst, src)
	}
	if n <= 64 {
		*(*[32]byte)(dst) = *(*[32]byte)(src)
		*(*[32]byte)(dst[n-32:]) = *(*[32]byte)(src[n-32:])
		return n
	}
	if n <= 128 {
		*(*[32]byte)(dst) = *(*[32]byte)(src)
		*(*[32]byte)(dst[32:]) = *(*[32]byte)(src[32:])
		if n > 96 {
			*(*[32]byte)(dst[64:]) = *(*[32]byte)(src[64:])
		}
		*(*[32]byte)(dst[n-32:]) = *(*[32]byte)(src[n-32:])
		return n
	}
	if n <= 256 {
		_ = dst[n-1]
		i := 0
		for ; i+32 < n; i += 32 {
			*(*[32]byte)(dst[i:]) = *(*[32]byte)(src[i:])
		}
		*(*[32]byte)(dst[n-32:]) = *(*[32]byte)(src[n-32:])
		return n
	}
	return copy(dst[:n], src)
}

func scanBlitBytes(dst, src []byte) int {
	return scanBlitSmall(dst, src)
}

func scanWriteFixedUint8(dst []byte, v uint32) {
	_ = dst[7]
	hi := v / 10_000
	lo := v - hi*10_000
	a := hi / 100
	c := lo / 100
	binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[a])
	binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[hi-a*100])
	binary.LittleEndian.PutUint16(dst[4:], canonicalDecimalPairU16[c])
	binary.LittleEndian.PutUint16(dst[6:], canonicalDecimalPairU16[lo-c*100])
}

func scanWriteCanonicalUint6(dst []byte, v uint64) int {
	if v < 100 {
		if v < 10 {
			dst[0] = byte(v) + '0'
			return 1
		}
		binary.LittleEndian.PutUint16(dst, canonicalDecimalPairU16[v])
		return 2
	}
	if v < 10_000 {
		q := v / 100
		if v < 1_000 {
			dst[0] = byte(q) + '0'
			binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[v-q*100])
			return 3
		}
		binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[q])
		binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[v-q*100])
		return 4
	}
	leading := v / 10_000
	rest := v - leading*10_000
	mid := rest / 100
	if v < 100_000 {
		dst[0] = byte(leading) + '0'
		binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[mid])
		binary.LittleEndian.PutUint16(dst[3:], canonicalDecimalPairU16[rest-mid*100])
		return 5
	}
	binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[leading])
	binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[mid])
	binary.LittleEndian.PutUint16(dst[4:], canonicalDecimalPairU16[rest-mid*100])
	return 6
}

func scanWriteCanonicalInt(dst []byte, v int64) int {
	if v >= 0 {
		if v < 1_000_000 {
			return scanWriteCanonicalUint6(dst, uint64(v))
		}
		return len(strconv.AppendUint(dst[:0], uint64(v), 10))
	}
	if v > -1_000_000 {
		dst[0] = '-'
		return 1 + scanWriteCanonicalUint6(dst[1:], uint64(-v))
	}
	return len(strconv.AppendInt(dst[:0], v, 10))
}

func scanWriteCompactDate12(dst []byte, ordinal int32) {
	writeCompactDate12Fast(dst, ordinal)
}

func scanReadBitsAt(data []byte, bitPos, width int) (uint64, bool) {
	if width == 0 {
		return 0, true
	}
	byteAt := bitPos >> 3
	shift := uint(bitPos & 7)
	mask := uint64(1)<<uint(width) - 1
	if byteAt+8 <= len(data) {
		return (binary.LittleEndian.Uint64(data[byteAt:]) >> shift) & mask, true
	}
	var out uint64
	rem := width
	got := uint(0)
	cur := byteAt
	s := shift
	for rem > 0 {
		if cur >= len(data) {
			return 0, false
		}
		out |= uint64(data[cur]>>s) << got
		take := 8 - int(s)
		if take > rem {
			take = rem
		}
		got += uint(take)
		rem -= take
		s = 0
		cur++
	}
	return out & mask, true
}

func scanCopyFast(dst, src []byte) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	if n <= 16 {
		if n >= 8 {
			binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src))
			binary.LittleEndian.PutUint64(dst[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
			return n
		}
		if n >= 4 {
			binary.LittleEndian.PutUint32(dst, binary.LittleEndian.Uint32(src))
			binary.LittleEndian.PutUint32(dst[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
			return n
		}
		dst[0] = src[0]
		if n > 1 {
			dst[n-1] = src[n-1]
			if n == 3 {
				dst[1] = src[1]
			}
		}
		return n
	}
	if n <= 32 {
		*(*[16]byte)(dst) = *(*[16]byte)(src)
		*(*[16]byte)(dst[n-16:]) = *(*[16]byte)(src[n-16:])
		return n
	}
	return scanBlitLarge(dst, src)
}

func (d *CompactPrimaryScanDecoder) appendFastRow(
	dst []byte,
	meta *compactPrimaryScanShape,
	maxRow uint32,
	shape, row, ordinal int,
) ([]byte, bool) {
	if row < 0 || row >= int(d.leafRows) || ordinal < 0 || ordinal >= int(d.shapeRows[shape]) {
		return dst, false
	}
	start := len(dst)
	need := int(maxRow)
	if cap(dst)-start < need {
		grown := make([]byte, start, max(cap(dst)*2, start+need))
		copy(grown, dst[:start])
		dst = grown
	}
	out := dst[:start+need]
	pos := start
	holes := int(meta.holes)
	ops := d.holeOps[meta.first : int(meta.first)+holes]
	static := meta.static
	dateLimit := int32(compactDaysBeforeYear(10_000))
	frags := d.fragments[:]
	fragsLen := len(frags)
	outLen := len(out)
	dict := d.dictionary[:]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case scanHoleDictFrag16:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
					id = int(rawID)
				}
			}
			if id >= int(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + id
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			if fs+16 <= fragsLen && pos+16 <= outLen {
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fe - fs
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fe])
			}
		case scanHoleDictFrag32:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
					id = int(rawID)
				}
			}
			if id >= int(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + id
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			if fs+32 <= fragsLen && pos+32 <= outLen {
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fe - fs
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fe])
			}
		case scanHoleDictFrag:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
					id = int(rawID)
				}
			}
			if id >= int(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + id
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			fragLen := fe - fs
			if fragLen <= 128 && fs+fragLen <= fragsLen {
				pos += scanBlitLarge(out[pos:], frags[fs:fe])
			} else {
				pos += copy(out[pos:], frags[fs:fe])
			}
		case scanHoleRankAffine:
			value := op.base + op.step*int64(row)
			if value < 0 {
				return out[:start], false
			}
			if len(op.data) != 0 {
				pos += scanCopyFast(out[pos:], op.data)
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			digits := pos
			if op.pad != 0 && op.width == 8 && value < 100_000_000 {
				scanWriteFixedUint8(out[pos:], uint32(value))
				pos += 8
			} else if value < 1_000_000 {
				pos += scanWriteCanonicalUint6(out[pos:], uint64(value))
			} else {
				pos = len(strconv.AppendUint(out[:pos], uint64(value), 10))
			}
			if op.pad != 0 && op.width != 8 {
				width := int(op.width)
				n := pos - digits
				if n > width {
					return out[:start], false
				}
				if n < width {
					gap := width - n
					copy(out[digits+gap:pos+gap], out[digits:pos])
					for at := digits; at < digits+gap; at++ {
						out[at] = '0'
					}
					pos += gap
				}
			}
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanHoleFOR:
			var offset uint64
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
				} else {
					var ok bool
					offset, ok = scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
				}
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			pos += scanWriteCanonicalInt(out[pos:], op.base+int64(offset))
		case scanHoleDate:
			var offset uint64
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
				} else {
					var ok bool
					offset, ok = scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
				}
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			day := int32(op.base) + int32(offset)
			if day >= 0 && day < dateLimit {
				scanWriteCompactDate12(out[pos:], day)
				pos += 12
			} else {
				tmp := appendCompactDateArithmetic(out[:pos], day)
				if len(tmp) > len(out) {
					out = tmp
				}
				pos = len(tmp)
			}
		default:
			return out[:start], false
		}
	}
	tailStart := uint32(0)
	if holes != 0 {
		tailStart = meta.ends[holes-1]
	}
	pos += scanCopyFast(out[pos:], static[tailStart:meta.ends[holes]])
	return out[:pos], true
}
