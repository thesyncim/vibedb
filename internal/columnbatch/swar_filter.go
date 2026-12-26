package columnbatch

import (
	"encoding/binary"
	"math/bits"
)

// Pure-safe-Go 64-bit SWAR constants (zero unsafe).
const (
	swarLo8   uint64 = 0x0101010101010101
	swarHi8   uint64 = 0x8080808080808080
	swarMid8  uint64 = 0x7F7F7F7F7F7F7F7F
	swarLo4   uint64 = 0x1111111111111111
	swarHi4   uint64 = 0x8888888888888888
	swarMid4  uint64 = 0x7777777777777777
	swarEven2 uint64 = 0x5555555555555555
)

// swarEq8 returns a word with bit 7 of each byte set iff that byte equals bcast's byte.
// Completely borrow-free (immune to the 0x0100 borrow hazard of (x-lo)&^x&hi).
func swarEq8(word, bcast uint64) uint64 {
	x := word ^ bcast
	return ^(((x & swarMid8) + swarMid8) | x) & swarHi8
}

// swarLt8 returns a word with bit 7 of each byte set iff unsigned byte a_i < b_i.
// Completely borrow-free across all 8 lanes for all byte values [0, 255].
func swarLt8(a, b, bLo uint64) uint64 {
	aLo := a & swarMid8
	ltLo := ^((aLo | swarHi8) - bLo)
	return ((^a & b) | (^(a ^ b) & ltLo)) & swarHi8
}

// swarEq4 returns a word with bit 3 of each nibble set iff that nibble equals bcast's nibble.
func swarEq4(word, bcast uint64) uint64 {
	x := word ^ bcast
	return ^(((x & swarMid4) + swarMid4) | x) & swarHi4
}

// swarLt4 returns a word with bit 3 of each nibble set iff unsigned nibble a_i < b_i.
func swarLt4(a, b, bLo uint64) uint64 {
	aLo := a & swarMid4
	ltLo := ^((aLo | swarHi4) - bLo)
	return ((^a & b) | (^(a ^ b) & ltLo)) & swarHi4
}

// swarEq2 returns a word with bit 0 of each 2-bit lane set iff that lane equals bcast's lane.
func swarEq2(word, bcast uint64) uint64 {
	x := word ^ bcast
	return ^(x | (x >> 1)) & swarEven2
}

// swarFilterPacked evaluates lo <= code <= hi directly over bit-packed unsigned
// codes of width bw in {0, 1, 2, 4, 8} without unpacking integers.
// If maxValid < (1<<bw)-1, every code is fail-closed validated <= maxValid.
// Caller must pass len(packed) == packedByteLen(rows, bw) and lo <= hi.
// Returns handled=false for bw outside {0, 1, 2, 4, 8}.
func swarFilterPacked(
	ci *stripeColInfo,
	packed []byte,
	rows, bw int,
	lo, hi, maxValid uint32,
	dst []uint32,
) ([]uint32, bool, error) {
	if rows == 0 || (ci != nil && ci.allNull) {
		return dst, true, nil
	}
	if lo > maxValid || lo > hi {
		// Validate no OOB code? Even if empty match, check only if caller requires full check.
		return dst, true, nil
	}
	if hi > maxValid {
		hi = maxValid
	}
	hasNulls := ci != nil && ci.hasNulls
	fullMax := uint32((1 << uint(bw)) - 1)
	checkOOB := bw > 0 && maxValid < fullMax

	switch bw {
	case 0:
		if lo == 0 {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case 1:
		fullWords := rows >> 6
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			var mask uint64
			switch {
			case lo == 0 && hi == 1:
				mask = ^uint64(0)
			case lo == 0:
				mask = ^word
			default:
				mask = word
			}
			if hasNulls {
				mask &^= binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
			}
			if mask == 0 {
				continue
			}
			base := uint32(w << 6)
			for mask != 0 {
				bit := bits.TrailingZeros64(mask)
				dst = append(dst, base+uint32(bit))
				mask &= mask - 1
			}
		}
		if rem := rows & 63; rem != 0 {
			byteStart := fullWords * 8
			var word uint64
			for k := 0; byteStart+k < len(packed); k++ {
				word |= uint64(packed[byteStart+k]) << uint(k*8)
			}
			var mask uint64
			switch {
			case lo == 0 && hi == 1:
				mask = ^uint64(0)
			case lo == 0:
				mask = ^word
			default:
				mask = word
			}
			mask &= (uint64(1) << uint(rem)) - 1
			if hasNulls {
				mask &^= binary.LittleEndian.Uint64(ci.nullData[fullWords*8 : fullWords*8+8])
			}
			base := uint32(fullWords << 6)
			for mask != 0 {
				bit := bits.TrailingZeros64(mask)
				dst = append(dst, base+uint32(bit))
				mask &= mask - 1
			}
		}
		return dst, true, nil

	case 2:
		if lo == 0 && hi == 3 && !checkOOB {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
			return dst, true, nil
		}
		// Build 2-bit range mode once outside the hot loop.
		// 0=eq, 1=0..1, 2=2..3, 3=1..2, 4=not excl, 5=all
		mode := 5
		var bcast uint64
		switch {
		case lo == hi:
			mode = 0
			bcast = uint64(lo) * swarEven2
		case lo == 0 && hi == 1:
			mode = 1
		case lo == 2 && hi == 3:
			mode = 2
		case lo == 1 && hi == 2:
			mode = 3
		case lo == 0 && hi == 2:
			mode = 4
			bcast = uint64(3) * swarEven2
		case lo == 1 && hi == 3:
			mode = 4
			bcast = 0
		}
		fullWords := rows >> 5
		limitBcast := uint64(maxValid) * swarEven2
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB {
				// Valid 2-bit codes satisfy code <= maxValid (maxValid in {0,1,2}).
				if maxValid == 2 && (word&(word>>1)&swarEven2) != 0 {
					return dst, true, ErrCorruptStream
				}
				if maxValid == 1 && ((word>>1)&swarEven2) != 0 {
					return dst, true, ErrCorruptStream
				}
				if maxValid == 0 && word != 0 {
					return dst, true, ErrCorruptStream
				}
				_ = limitBcast
			}
			var mask uint64
			switch mode {
			case 0:
				mask = swarEq2(word, bcast)
			case 1:
				mask = ^(word >> 1) & swarEven2
			case 2:
				mask = (word >> 1) & swarEven2
			case 3:
				mask = (word ^ (word >> 1)) & swarEven2
			case 4:
				mask = ^swarEq2(word, bcast) & swarEven2
			default:
				mask = swarEven2
			}
			if mask == 0 {
				continue
			}
			base := uint32(w << 5)
			if !hasNulls {
				for mask != 0 {
					bit := bits.TrailingZeros64(mask)
					dst = append(dst, base+uint32(bit>>1))
					mask &= mask - 1
				}
			} else {
				for mask != 0 {
					bit := bits.TrailingZeros64(mask)
					row := int(base) + (bit >> 1)
					if !ci.isNull(row) {
						dst = append(dst, uint32(row))
					}
					mask &= mask - 1
				}
			}
		}
		for i := fullWords << 5; i < rows; i++ {
			c := uint32((packed[i>>2] >> uint((i&3)*2)) & 3)
			if c > maxValid {
				return dst, true, ErrCorruptStream
			}
			if c >= lo && c <= hi && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case 4:
		if lo == 0 && hi == 15 && !checkOOB {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
			return dst, true, nil
		}
		fullWords := rows >> 4
		limit := uint64(maxValid+1) * swarLo4
		limitLo := limit & swarMid4
		isEq := lo == hi
		eqBcast := uint64(lo) * swarLo4
		loBcast := uint64(lo) * swarLo4
		loBcastLo := loBcast & swarMid4
		hiP1 := uint64(hi+1) * swarLo4
		hiP1Lo := hiP1 & swarMid4
		checkLo := lo > 0
		checkHi := hi < 15

		if !hasNulls && !checkOOB && isEq {
			for w := 0; w < fullWords; w++ {
				word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
				mask := swarEq4(word, eqBcast)
				if mask == 0 {
					continue
				}
				base := uint32(w << 4)
				for mask != 0 {
					bit := bits.TrailingZeros64(mask)
					dst = append(dst, base+uint32(bit>>2))
					mask &= mask - 1
				}
			}
		} else {
			for w := 0; w < fullWords; w++ {
				word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
				if checkOOB && (swarLt4(word, limit, limitLo)^swarHi4) != 0 {
					return dst, true, ErrCorruptStream
				}
				var mask uint64
				if isEq {
					mask = swarEq4(word, eqBcast)
				} else {
					mask = swarHi4
					if checkLo {
						mask &^= swarLt4(word, loBcast, loBcastLo)
					}
					if checkHi {
						mask &= swarLt4(word, hiP1, hiP1Lo)
					}
				}
				if mask == 0 {
					continue
				}
				base := uint32(w << 4)
				if !hasNulls {
					for mask != 0 {
						bit := bits.TrailingZeros64(mask)
						dst = append(dst, base+uint32(bit>>2))
						mask &= mask - 1
					}
				} else {
					for mask != 0 {
						bit := bits.TrailingZeros64(mask)
						row := int(base) + (bit >> 2)
						if !ci.isNull(row) {
							dst = append(dst, uint32(row))
						}
						mask &= mask - 1
					}
				}
			}
		}
		for i := fullWords << 4; i < rows; i++ {
			c := uint32((packed[i>>1] >> uint((i&1)*4)) & 0x0f)
			if c > maxValid {
				return dst, true, ErrCorruptStream
			}
			if c >= lo && c <= hi && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case 8:
		if lo == 0 && hi == 255 && !checkOOB {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
			return dst, true, nil
		}
		fullWords := rows >> 3
		limit := uint64(maxValid+1) * swarLo8
		limitLo := limit & swarMid8
		isEq := lo == hi
		eqBcast := uint64(lo) * swarLo8
		loBcast := uint64(lo) * swarLo8
		loBcastLo := loBcast & swarMid8
		hiP1 := uint64(hi+1) * swarLo8
		hiP1Lo := hiP1 & swarMid8
		checkLo := lo > 0
		checkHi := hi < 255

		if !hasNulls && !checkOOB && isEq {
			for w := 0; w < fullWords; w++ {
				word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
				mask := swarEq8(word, eqBcast)
				if mask == 0 {
					continue
				}
				base := uint32(w << 3)
				for mask != 0 {
					bit := bits.TrailingZeros64(mask)
					dst = append(dst, base+uint32(bit>>3))
					mask &= mask - 1
				}
			}
		} else {
			for w := 0; w < fullWords; w++ {
				word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
				if checkOOB && (swarLt8(word, limit, limitLo)^swarHi8) != 0 {
					return dst, true, ErrCorruptStream
				}
				var mask uint64
				if isEq {
					mask = swarEq8(word, eqBcast)
				} else {
					mask = swarHi8
					if checkLo {
						mask &^= swarLt8(word, loBcast, loBcastLo)
					}
					if checkHi {
						mask &= swarLt8(word, hiP1, hiP1Lo)
					}
				}
				if mask == 0 {
					continue
				}
				base := uint32(w << 3)
				if !hasNulls {
					for mask != 0 {
						bit := bits.TrailingZeros64(mask)
						dst = append(dst, base+uint32(bit>>3))
						mask &= mask - 1
					}
				} else {
					for mask != 0 {
						bit := bits.TrailingZeros64(mask)
						row := int(base) + (bit >> 3)
						if !ci.isNull(row) {
							dst = append(dst, uint32(row))
						}
						mask &= mask - 1
					}
				}
			}
		}
		for i := fullWords << 3; i < rows; i++ {
			c := uint32(packed[i])
			if c > maxValid {
				return dst, true, ErrCorruptStream
			}
			if c >= lo && c <= hi && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// swarFilterPackedBitset evaluates arbitrary dictionary-code membership
// ((matchBits[c>>6] >> (c&63)) & 1) != 0 directly over bit-packed unsigned
// codes of width bw in {0, 1, 2, 4, 8} without unpacking to []uint32.
// Every code is fail-closed validated <= maxValid.
// Returns handled=false for bw outside {0, 1, 2, 4, 8}.
func swarFilterPackedBitset(
	ci *stripeColInfo,
	packed []byte,
	rows, bw int,
	matchBits []uint64,
	maxValid uint32,
	dst []uint32,
) ([]uint32, bool, error) {
	if rows == 0 || (ci != nil && ci.allNull) {
		return dst, true, nil
	}
	if len(matchBits) == 0 {
		return dst, true, nil
	}
	hasNulls := ci != nil && ci.hasNulls
	fullMax := uint32((1 << uint(bw)) - 1)
	checkOOB := bw > 0 && maxValid < fullMax

	switch bw {
	case 0:
		if matchBits[0]&1 != 0 {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case 1:
		m0 := matchBits[0] & 3
		if checkOOB {
			// maxValid == 0: fail closed if any code bit is 1.
			fullWords := rows >> 6
			for w := 0; w < fullWords; w++ {
				if binary.LittleEndian.Uint64(packed[w*8:w*8+8]) != 0 {
					return dst, true, ErrCorruptStream
				}
			}
			if rem := rows & 63; rem != 0 {
				byteStart := fullWords * 8
				var word uint64
				for k := 0; byteStart+k < len(packed); k++ {
					word |= uint64(packed[byteStart+k]) << uint(k*8)
				}
				if word&((uint64(1)<<uint(rem))-1) != 0 {
					return dst, true, ErrCorruptStream
				}
			}
			if m0&1 != 0 {
				if ci != nil {
					return emitAllNonNull(ci, dst), true, nil
				}
				for i := 0; i < rows; i++ {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}
		switch m0 {
		case 0:
			return dst, true, nil
		case 1:
			return swarFilterPacked(ci, packed, rows, 1, 0, 0, maxValid, dst)
		case 2:
			return swarFilterPacked(ci, packed, rows, 1, 1, 1, maxValid, dst)
		default:
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
			return dst, true, nil
		}

	case 2:
		m0 := matchBits[0] & 0xF
		if m0 == 0 && !checkOOB {
			return dst, true, nil
		}
		// Fast dispatch for contiguous ranges.
		switch m0 {
		case 1:
			return swarFilterPacked(ci, packed, rows, 2, 0, 0, maxValid, dst)
		case 2:
			return swarFilterPacked(ci, packed, rows, 2, 1, 1, maxValid, dst)
		case 4:
			return swarFilterPacked(ci, packed, rows, 2, 2, 2, maxValid, dst)
		case 8:
			return swarFilterPacked(ci, packed, rows, 2, 3, 3, maxValid, dst)
		case 3:
			return swarFilterPacked(ci, packed, rows, 2, 0, 1, maxValid, dst)
		case 6:
			return swarFilterPacked(ci, packed, rows, 2, 1, 2, maxValid, dst)
		case 12:
			return swarFilterPacked(ci, packed, rows, 2, 2, 3, maxValid, dst)
		case 7:
			return swarFilterPacked(ci, packed, rows, 2, 0, 2, maxValid, dst)
		case 14:
			return swarFilterPacked(ci, packed, rows, 2, 1, 3, maxValid, dst)
		case 15:
			if !checkOOB {
				if ci != nil {
					return emitAllNonNull(ci, dst), true, nil
				}
				for i := 0; i < rows; i++ {
					dst = append(dst, uint32(i))
				}
				return dst, true, nil
			}
			return swarFilterPacked(ci, packed, rows, 2, 0, 3, maxValid, dst)
		}
		// Remaining non-contiguous 2-bit masks (5={0,2}, 9={0,3}, 10={1,3}, 11={0,1,3}, 13={0,2,3}):
		// word-parallel lookup across 32 codes per uint64 load.
		fullWords := rows >> 5
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB {
				if maxValid == 2 && (word&(word>>1)&swarEven2) != 0 {
					return dst, true, ErrCorruptStream
				}
				if maxValid == 1 && ((word>>1)&swarEven2) != 0 {
					return dst, true, ErrCorruptStream
				}
				if maxValid == 0 && word != 0 {
					return dst, true, ErrCorruptStream
				}
			}
			var mm uint32
			for k := 0; k < 32; k++ {
				mm |= uint32((m0>>((word>>uint(k*2))&3))&1) << uint(k)
			}
			if hasNulls {
				mm &^= uint32(binary.LittleEndian.Uint64(ci.nullData[(w>>1)*8:]) >> uint((w&1)*32))
			}
			if mm == 0 {
				continue
			}
			base := uint32(w << 5)
			for mm != 0 {
				tz := bits.TrailingZeros32(mm)
				dst = append(dst, base+uint32(tz))
				mm &= mm - 1
			}
		}
		for i := fullWords << 5; i < rows; i++ {
			c := uint32((packed[i>>2] >> uint((i&3)*2)) & 3)
			if c > maxValid {
				return dst, true, ErrCorruptStream
			}
			if (m0>>c)&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case 4:
		m0 := uint32(matchBits[0] & 0xFFFF)
		if m0 == 0 && !checkOOB {
			return dst, true, nil
		}
		fullWords := rows >> 4
		limit := uint64(maxValid+1) * swarLo4
		limitLo := limit & swarMid4
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB && (swarLt4(word, limit, limitLo)^swarHi4) != 0 {
				return dst, true, ErrCorruptStream
			}
			// 16-nibble branchless bitset-lookup into a 16-bit match mask.
			mm := uint16(
				((m0 >> (word & 15)) & 1) |
					(((m0 >> ((word >> 4) & 15)) & 1) << 1) |
					(((m0 >> ((word >> 8) & 15)) & 1) << 2) |
					(((m0 >> ((word >> 12) & 15)) & 1) << 3) |
					(((m0 >> ((word >> 16) & 15)) & 1) << 4) |
					(((m0 >> ((word >> 20) & 15)) & 1) << 5) |
					(((m0 >> ((word >> 24) & 15)) & 1) << 6) |
					(((m0 >> ((word >> 28) & 15)) & 1) << 7) |
					(((m0 >> ((word >> 32) & 15)) & 1) << 8) |
					(((m0 >> ((word >> 36) & 15)) & 1) << 9) |
					(((m0 >> ((word >> 40) & 15)) & 1) << 10) |
					(((m0 >> ((word >> 44) & 15)) & 1) << 11) |
					(((m0 >> ((word >> 48) & 15)) & 1) << 12) |
					(((m0 >> ((word >> 52) & 15)) & 1) << 13) |
					(((m0 >> ((word >> 56) & 15)) & 1) << 14) |
					(((m0 >> ((word >> 60) & 15)) & 1) << 15),
			)
			if hasNulls {
				mm &^= uint16(binary.LittleEndian.Uint64(ci.nullData[(w>>2)*8:]) >> uint((w&3)*16))
			}
			if mm == 0 {
				continue
			}
			base := uint32(w << 4)
			for mm != 0 {
				tz := bits.TrailingZeros16(mm)
				dst = append(dst, base+uint32(tz))
				mm &= mm - 1
			}
		}
		for i := fullWords << 4; i < rows; i++ {
			c := uint32((packed[i>>1] >> uint((i&1)*4)) & 0x0f)
			if c > maxValid {
				return dst, true, ErrCorruptStream
			}
			if (m0>>c)&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case 8:
		var mb [4]uint64
		copy(mb[:], matchBits)
		m0 := mb[0]
		fullWords := rows >> 3
		limit := uint64(maxValid+1) * swarLo8
		limitLo := limit & swarMid8

		if maxValid < 64 && mb[1] == 0 && mb[2] == 0 && mb[3] == 0 {
			// Single-register 64-entry dictionary fast path (8 bytes/iter, zero unpack).
			for w := 0; w < fullWords; w++ {
				word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
				if checkOOB && (swarLt8(word, limit, limitLo)^swarHi8) != 0 {
					return dst, true, ErrCorruptStream
				}
				mm := uint8(
					((m0 >> (word & 63)) & 1) |
						(((m0 >> ((word >> 8) & 63)) & 1) << 1) |
						(((m0 >> ((word >> 16) & 63)) & 1) << 2) |
						(((m0 >> ((word >> 24) & 63)) & 1) << 3) |
						(((m0 >> ((word >> 32) & 63)) & 1) << 4) |
						(((m0 >> ((word >> 40) & 63)) & 1) << 5) |
						(((m0 >> ((word >> 48) & 63)) & 1) << 6) |
						(((m0 >> ((word >> 56) & 63)) & 1) << 7),
				)
				if hasNulls {
					mm &^= uint8(binary.LittleEndian.Uint64(ci.nullData[(w>>3)*8:]) >> uint((w&7)*8))
				}
				if mm == 0 {
					continue
				}
				base := uint32(w << 3)
				for mm != 0 {
					tz := bits.TrailingZeros8(mm)
					dst = append(dst, base+uint32(tz))
					mm &= mm - 1
				}
			}
		} else {
			// General 256-entry bitset fast path (8 bytes/iter, zero unpack).
			for w := 0; w < fullWords; w++ {
				word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
				if checkOOB && (swarLt8(word, limit, limitLo)^swarHi8) != 0 {
					return dst, true, ErrCorruptStream
				}
				b0 := word & 0xff
				b1 := (word >> 8) & 0xff
				b2 := (word >> 16) & 0xff
				b3 := (word >> 24) & 0xff
				b4 := (word >> 32) & 0xff
				b5 := (word >> 40) & 0xff
				b6 := (word >> 48) & 0xff
				b7 := word >> 56
				mm := uint8(
					((mb[b0>>6] >> (b0 & 63)) & 1) |
						(((mb[b1>>6] >> (b1 & 63)) & 1) << 1) |
						(((mb[b2>>6] >> (b2 & 63)) & 1) << 2) |
						(((mb[b3>>6] >> (b3 & 63)) & 1) << 3) |
						(((mb[b4>>6] >> (b4 & 63)) & 1) << 4) |
						(((mb[b5>>6] >> (b5 & 63)) & 1) << 5) |
						(((mb[b6>>6] >> (b6 & 63)) & 1) << 6) |
						(((mb[b7>>6] >> (b7 & 63)) & 1) << 7),
				)
				if hasNulls {
					mm &^= uint8(binary.LittleEndian.Uint64(ci.nullData[(w>>3)*8:]) >> uint((w&7)*8))
				}
				if mm == 0 {
					continue
				}
				base := uint32(w << 3)
				for mm != 0 {
					tz := bits.TrailingZeros8(mm)
					dst = append(dst, base+uint32(tz))
					mm &= mm - 1
				}
			}
		}
		for i := fullWords << 3; i < rows; i++ {
			c := uint32(packed[i])
			if c > maxValid {
				return dst, true, ErrCorruptStream
			}
			if (mb[c>>6]>>(c&63))&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// filterCodesBitsetU32 appends row indices in [rowLo, rowHi) where
// ((matchBits[c>>6] >> (c&63)) & 1) != 0 with 8-wide unrolled branchless
// bitset lookup and fail-closed c < dictCount validation.
func filterCodesBitsetU32(
	ci *stripeColInfo,
	codes []uint32,
	rowLo, rowHi int,
	dictCount int,
	matchBits []uint64,
	dst []uint32,
) ([]uint32, error) {
	hasNulls := ci != nil && ci.hasNulls
	dc := uint32(dictCount)
	i := rowLo
	if dictCount <= 64 {
		m0 := matchBits[0]
		for ; i+8 <= rowHi; i += 8 {
			cw := codes[i : i+8 : i+8]
			c0, c1, c2, c3 := cw[0], cw[1], cw[2], cw[3]
			c4, c5, c6, c7 := cw[4], cw[5], cw[6], cw[7]
			if (c0 | c1 | c2 | c3 | c4 | c5 | c6 | c7) >= dc {
				if c0 >= dc || c1 >= dc || c2 >= dc || c3 >= dc || c4 >= dc || c5 >= dc || c6 >= dc || c7 >= dc {
					return dst, ErrCorruptStream
				}
			}
			mm := uint8(
				((m0 >> (c0 & 63)) & 1) |
					(((m0 >> (c1 & 63)) & 1) << 1) |
					(((m0 >> (c2 & 63)) & 1) << 2) |
					(((m0 >> (c3 & 63)) & 1) << 3) |
					(((m0 >> (c4 & 63)) & 1) << 4) |
					(((m0 >> (c5 & 63)) & 1) << 5) |
					(((m0 >> (c6 & 63)) & 1) << 6) |
					(((m0 >> (c7 & 63)) & 1) << 7),
			)
			if hasNulls {
				nw := uint8(binary.LittleEndian.Uint64(ci.nullData[(i>>6)*8:]) >> (uint(i) & 63))
				mm &^= nw
			}
			if mm == 0 {
				continue
			}
			base := uint32(i)
			for mm != 0 {
				tz := bits.TrailingZeros8(mm)
				dst = append(dst, base+uint32(tz))
				mm &= mm - 1
			}
		}
		for ; i < rowHi; i++ {
			c := codes[i]
			if c >= dc {
				return dst, ErrCorruptStream
			}
			if (m0>>(c&63))&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	for ; i+8 <= rowHi; i += 8 {
		cw := codes[i : i+8 : i+8]
		c0, c1, c2, c3 := cw[0], cw[1], cw[2], cw[3]
		c4, c5, c6, c7 := cw[4], cw[5], cw[6], cw[7]
		if (c0 | c1 | c2 | c3 | c4 | c5 | c6 | c7) >= dc {
			if c0 >= dc || c1 >= dc || c2 >= dc || c3 >= dc || c4 >= dc || c5 >= dc || c6 >= dc || c7 >= dc {
				return dst, ErrCorruptStream
			}
		}
		mm := uint8(
			((matchBits[c0>>6] >> (c0 & 63)) & 1) |
				(((matchBits[c1>>6] >> (c1 & 63)) & 1) << 1) |
				(((matchBits[c2>>6] >> (c2 & 63)) & 1) << 2) |
				(((matchBits[c3>>6] >> (c3 & 63)) & 1) << 3) |
				(((matchBits[c4>>6] >> (c4 & 63)) & 1) << 4) |
				(((matchBits[c5>>6] >> (c5 & 63)) & 1) << 5) |
				(((matchBits[c6>>6] >> (c6 & 63)) & 1) << 6) |
				(((matchBits[c7>>6] >> (c7 & 63)) & 1) << 7),
		)
		if hasNulls {
			nw := uint8(binary.LittleEndian.Uint64(ci.nullData[(i>>6)*8:]) >> (uint(i) & 63))
			mm &^= nw
		}
		if mm == 0 {
			continue
		}
		base := uint32(i)
		for mm != 0 {
			tz := bits.TrailingZeros8(mm)
			dst = append(dst, base+uint32(tz))
			mm &= mm - 1
		}
	}
	for ; i < rowHi; i++ {
		c := codes[i]
		if c >= dc {
			return dst, ErrCorruptStream
		}
		if (matchBits[c>>6]>>(c&63))&1 != 0 && (!hasNulls || !ci.isNull(i)) {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}
