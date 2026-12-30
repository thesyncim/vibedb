package storeio

import "encoding/binary"

// seek primes an admitted scalar stream at an arbitrary ordinal. Fixed-width
// streams seek directly; delta and alphabet streams replay only metadata from
// their nearest 64-row restart. Unsupported representations keep random-rank
// decoding. No rendered values or additional retained storage are needed.
func (s *compactStreamSequentialState) seek(v *compactStreamView, row int) {
	if row < 0 || row >= int(v.count) {
		return
	}
	var next compactStreamSequentialState
	switch v.kind {
	case compactStreamDictionary, compactStreamFOR, compactStreamDate:
		data := v.data
		width := int(v.width)
		switch v.kind {
		case compactStreamDictionary:
			if width > 16 {
				return
			}
		case compactStreamFOR:
			if len(data) < 8 || width > 56 {
				return
			}
			data = data[8:]
		case compactStreamDate:
			if len(data) < 4 || width > 56 {
				return
			}
			data = data[4:]
		}
		bit := row * width
		if bit+width > len(data)*8 {
			return
		}
		next.cursor = int32(bit / 8)
		if shift := bit & 7; shift != 0 {
			next.value = int64(data[next.cursor] >> shift)
			next.bit = int32(8 - shift)
			next.cursor++
		}
	case compactStreamDelta, compactStreamDeltaPack, compactStreamPrefixInt:
		prefix := 0
		if v.kind == compactStreamPrefixInt {
			if len(v.data) < 2 || v.data[0]&2 != 0 {
				return
			}
			prefix = 2
		}
		within := row % compactStreamRestart
		if within != 0 {
			at := prefix + row/compactStreamRestart*4
			if at+4 > len(v.data) {
				return
			}
			next.cursor = int32(binary.LittleEndian.Uint32(v.data[at:]))
			if int(next.cursor) > len(v.data)-8 {
				return
			}
			next.value = int64(binary.LittleEndian.Uint64(v.data[next.cursor:]))
			next.cursor += 8
			packed := v.kind == compactStreamDeltaPack ||
				v.kind == compactStreamPrefixInt && v.data[0]&4 != 0
			if packed {
				if int(next.cursor) >= len(v.data) {
					return
				}
				next.width = v.data[next.cursor]
				next.cursor++
				if next.width > 64 || within*int(next.width) > (len(v.data)-int(next.cursor))*8 {
					return
				}
				if within > 1 && next.width > 0 {
					next.value = decodePackedDeltaSteps(next.value, v.data[next.cursor:], int(next.width), within-1)
				}
			} else {
				data := v.data
				cur := int(next.cursor)
				val := next.value
				for i := 1; i < within; i++ {
					if cur >= len(data) {
						return
					}
					var value uint64
					if b := data[cur]; b < 0x80 {
						value = uint64(b)
						cur++
					} else {
						var n int
						var ok bool
						value, n, ok = readCompactUvarint(data[cur:])
						if !ok {
							return
						}
						cur += n
					}
					val += int64(value>>1) ^ -int64(value&1)
				}
				next.cursor = int32(cur)
				next.value = val
			}
		}
	case compactStreamAlphabet:
		at := row / compactStreamRestart * 4
		if at+4 > len(v.data) || len(v.dictDir) < 2 {
			return
		}
		next.cursor = int32(binary.LittleEndian.Uint32(v.data[at:]))
		if int(next.cursor) >= len(v.data) {
			return
		}
		base, n, ok := readCompactUvarint(v.data[next.cursor:])
		if !ok || base > CommonPrimaryLeafMaxExtentBytes {
			return
		}
		next.value = int64(base)
		next.cursor += int32(n)
		if int(next.cursor) >= len(v.data) {
			return
		}
		next.width = v.data[next.cursor]
		next.cursor++
		rows := min(compactStreamRestart, int(v.count)-row/compactStreamRestart*compactStreamRestart)
		lengthBytes := (rows*int(next.width) + 7) / 8
		if next.width > 64 || lengthBytes > len(v.data)-int(next.cursor) {
			return
		}
		next.lengthBit = next.cursor * 8
		next.bit = (next.cursor + int32(lengthBytes)) * 8
		steps := row % compactStreamRestart
		lw := int(next.width)
		lBit, valBit, maxBit, elemW := int(next.lengthBit), int(next.bit), len(v.data)*8, int(v.width)
		if lw == 0 {
			// Equal lengths store no length bits, and an all-empty block ends
			// the stream here.
			valBit += steps * int(base) * elemW
			if valBit > maxBit {
				return
			}
		} else {
			var symbols int
			if lBit, symbols, ok = advanceAlphabetLengthBits(v.data, lBit, lw, steps, base, true); !ok {
				return
			}
			valBit += symbols * elemW
			if valBit > maxBit {
				return
			}
		}
		next.lengthBit = int32(lBit)
		next.bit = int32(valBit)
	default:
		return
	}
	next.next = int32(row)
	*s = next
}

func advanceAlphabetLengthBits(data []byte, lBit, lw, steps int, base uint64, checkLimit bool) (newBit, symbols int, ok bool) {
	if lw <= 16 {
		lenMask := (uint64(1) << uint(lw)) - 1
		uLW := uint(lw)
		var word uint64
		bitsLeft := 0
		for range steps {
			var delta uint64
			if bitsLeft < lw {
				byteOff := lBit >> 3
				if byteOff+8 <= len(data) {
					word = binary.LittleEndian.Uint64(data[byteOff:]) >> uint(lBit&7)
					bitsLeft = 64 - (lBit & 7)
					delta = word & lenMask
					word >>= uLW
					bitsLeft -= lw
				} else {
					delta = compactReadBits(data, lBit, lw)
					bitsLeft = 0
				}
			} else {
				delta = word & lenMask
				word >>= uLW
				bitsLeft -= lw
			}
			if checkLimit && base+delta > CommonPrimaryLeafMaxExtentBytes {
				return 0, 0, false
			}
			symbols += int(base + delta)
			lBit += lw
		}
		return lBit, symbols, true
	}
	for range steps {
		delta := compactReadBits(data, lBit, lw)
		if checkLimit && base+delta > CommonPrimaryLeafMaxExtentBytes {
			return 0, 0, false
		}
		symbols += int(base + delta)
		lBit += lw
	}
	return lBit, symbols, true
}

// skipAlphabet moves s on to a later row of the block it is in, and reports
// whether it could.
func (s *compactStreamSequentialState) skipAlphabet(v *compactStreamView, row int) bool {
	if int(s.next) == row {
		return true
	}
	if row < int(s.next) || row >= int(v.count) || int(s.next)%compactStreamRestart == 0 ||
		uint64(s.value) > CommonPrimaryLeafMaxExtentBytes ||
		row/compactStreamRestart != int(s.next)/compactStreamRestart {
		return false
	}
	skipped := row - int(s.next)
	var symbols int
	if lw := int(s.width); lw != 0 {
		lBit, sym, _ := advanceAlphabetLengthBits(v.data, int(s.lengthBit), lw, skipped, uint64(s.value), false)
		s.lengthBit = int32(lBit)
		symbols = sym
	} else {
		symbols = int(s.value) * skipped
	}
	s.bit += int32(symbols * int(v.width))
	s.next = int32(row)
	return true
}
