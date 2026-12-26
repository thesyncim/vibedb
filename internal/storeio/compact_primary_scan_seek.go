package storeio

import "encoding/binary"

// seek primes an admitted scalar stream at an arbitrary ordinal. Fixed-width
// streams seek directly; delta and alphabet streams replay only metadata from
// their nearest 64-row restart. Unsupported representations keep random-rank
// decoding. No rendered values or additional retained storage are needed.
func (s *compactStreamSequentialState) seek(v *compactStreamView, row int) {
	if row < 0 || row >= v.count {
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
		next.cursor = bit / 8
		if shift := bit & 7; shift != 0 {
			next.value = int64(data[next.cursor] >> shift)
			next.bit = 8 - shift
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
			next.cursor = int(binary.LittleEndian.Uint32(v.data[at:]))
			if next.cursor > len(v.data)-8 {
				return
			}
			next.value = int64(binary.LittleEndian.Uint64(v.data[next.cursor:]))
			next.cursor += 8
			packed := v.kind == compactStreamDeltaPack ||
				v.kind == compactStreamPrefixInt && v.data[0]&4 != 0
			if packed {
				if next.cursor >= len(v.data) {
					return
				}
				next.width = int(v.data[next.cursor])
				next.cursor++
				if next.width > 64 || within*next.width > (len(v.data)-next.cursor)*8 {
					return
				}
				if within > 1 && next.width > 0 {
					next.value = decodePackedDeltaSteps(next.value, v.data[next.cursor:], next.width, within-1)
				}
			} else {
				data := v.data
				cur := next.cursor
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
				next.cursor = cur
				next.value = val
			}
		}
	case compactStreamAlphabet:
		at := row / compactStreamRestart * 4
		if at+4 > len(v.data) || len(v.dictDir) < 2 {
			return
		}
		next.cursor = int(binary.LittleEndian.Uint32(v.data[at:]))
		if next.cursor >= len(v.data) {
			return
		}
		base, n, ok := readCompactUvarint(v.data[next.cursor:])
		if !ok || base > CommonPrimaryLeafMaxExtentBytes {
			return
		}
		next.value = int64(base)
		next.cursor += n
		if next.cursor >= len(v.data) {
			return
		}
		next.width = int(v.data[next.cursor])
		next.cursor++
		rows := min(compactStreamRestart, v.count-row/compactStreamRestart*compactStreamRestart)
		lengthBytes := (rows*next.width + 7) / 8
		if next.width > 64 || lengthBytes > len(v.data)-next.cursor {
			return
		}
		next.lengthBit = next.cursor * 8
		next.bit = (next.cursor + lengthBytes) * 8
		steps := row % compactStreamRestart
		lw := next.width
		lBit := next.lengthBit
		valBit := next.bit
		maxBit := len(v.data) * 8
		elemW := int(v.width)
		if lw == 0 {
			// Equal lengths store no length bits, and an all-empty block ends
			// the stream here.
			valBit += steps * int(base) * elemW
			if valBit > maxBit {
				return
			}
			steps = 0
		} else if lw <= 16 {
			data := v.data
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
					} else {
						delta = compactReadBits(data, lBit, lw)
						bitsLeft = 0
						goto gotDelta
					}
				}
				delta = word & lenMask
				word >>= uLW
				bitsLeft -= lw
			gotDelta:
				length := base + delta
				if length > CommonPrimaryLeafMaxExtentBytes {
					return
				}
				lBit += lw
				valBit += int(length) * elemW
				if valBit > maxBit {
					return
				}
			}
			steps = 0
		}
		for range steps {
			var delta uint64
			if lw <= 8 && (lBit&7)+lw <= 8 {
				delta = uint64((v.data[lBit>>3] >> uint(lBit&7)) & ((1 << uint(lw)) - 1))
			} else {
				delta = compactReadBits(v.data, lBit, lw)
			}
			length := base + delta
			if length > CommonPrimaryLeafMaxExtentBytes {
				return
			}
			lBit += lw
			valBit += int(length) * elemW
			if valBit > maxBit {
				return
			}
		}
		next.lengthBit = lBit
		next.bit = valBit
	default:
		return
	}
	next.next = row
	*s = next
}

// skipAlphabet moves s on to a later row of the block it is in, and reports
// whether it could.
func (s *compactStreamSequentialState) skipAlphabet(v *compactStreamView, row int) bool {
	if s.next == row {
		return true
	}
	if row < s.next || row >= v.count || s.next%compactStreamRestart == 0 ||
		uint64(s.value) > CommonPrimaryLeafMaxExtentBytes ||
		row/compactStreamRestart != s.next/compactStreamRestart {
		return false
	}
	skipped := row - s.next
	symbols := int(s.value) * skipped
	if lw := s.width; lw != 0 {
		lBit := s.lengthBit
		data := v.data
		if lw <= 16 {
			lenMask := (uint64(1) << uint(lw)) - 1
			uLW := uint(lw)
			var word uint64
			bitsLeft := 0
			for range skipped {
				if bitsLeft < lw {
					byteOff := lBit >> 3
					if byteOff+8 <= len(data) {
						word = binary.LittleEndian.Uint64(data[byteOff:]) >> uint(lBit&7)
						bitsLeft = 64 - (lBit & 7)
					} else {
						symbols += int(compactReadBits(data, lBit, lw))
						lBit += lw
						bitsLeft = 0
						continue
					}
				}
				symbols += int(word & lenMask)
				word >>= uLW
				bitsLeft -= lw
				lBit += lw
			}
		} else {
			for range skipped {
				symbols += int(compactReadBits(data, lBit, lw))
				lBit += lw
			}
		}
		s.lengthBit = lBit
	}
	s.bit += symbols * int(v.width)
	s.next = row
	return true
}
