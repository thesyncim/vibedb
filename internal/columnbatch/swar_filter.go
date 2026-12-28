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

// swarOOB2 reports whether any 2-bit code in word exceeds maxValid (0..2).
func swarOOB2(word uint64, maxValid uint32) bool {
	switch maxValid {
	case 2:
		return (word & (word >> 1) & swarEven2) != 0
	case 1:
		return ((word >> 1) & swarEven2) != 0
	case 0:
		return word != 0
	default:
		return false
	}
}

// compactEvenBits64 gathers bits at positions 0, 2, ..., 62 into bits 0..31.
func compactEvenBits64(v uint64) uint32 {
	v = (v | (v >> 1)) & 0x3333333333333333
	v = (v | (v >> 2)) & 0x0f0f0f0f0f0f0f0f
	v = (v | (v >> 4)) & 0x00ff00ff00ff00ff
	v = (v | (v >> 8)) & 0x0000ffff0000ffff
	return uint32(v | (v >> 16))
}

// compactNibbleHiBits64 gathers bits at positions 3, 7, ..., 63 into bits 0..15.
func compactNibbleHiBits64(v uint64) uint16 {
	v = (v & swarHi4) >> 3
	v = (v | (v >> 3)) & 0x0303030303030303
	v = (v | (v >> 6)) & 0x000f000f000f000f
	v = (v | (v >> 12)) & 0x000000ff000000ff
	return uint16(v | (v >> 24))
}

// compactByteHiBits64 gathers bits at positions 7, 15, ..., 63 into bits 0..7.
func compactByteHiBits64(v uint64) uint8 {
	return uint8((((v & swarHi8) >> 7) * 0x0102040810204080) >> 56)
}

// prepareU32Dst ensures dst has room for extra elements and returns a full-length
// working slice plus the starting write index, keeping 0 allocs when cap suffices.
func prepareU32Dst(dst []uint32, extra int) ([]uint32, int) {
	pos := len(dst)
	need := pos + extra
	if cap(dst) < need {
		grown := make([]uint32, need)
		copy(grown, dst)
		return grown, pos
	}
	return dst[:need], pos
}

// emitMask8U32 writes matching row indices base+bit for each set bit in mask.
// Uses branchless L1-resident LUT compaction whenever 8 slots are available.
func emitMask8U32(out []uint32, pos int, base uint32, mask uint8) int {
	if pos+8 <= len(out) {
		d := out[pos : pos+8 : pos+8]
		if mask == 0xff {
			d[0] = base
			d[1] = base + 1
			d[2] = base + 2
			d[3] = base + 3
			d[4] = base + 4
			d[5] = base + 5
			d[6] = base + 6
			d[7] = base + 7
			return pos + 8
		}
		off := &compressOffsets8[mask]
		d[0] = base + uint32(off[0])
		d[1] = base + uint32(off[1])
		d[2] = base + uint32(off[2])
		d[3] = base + uint32(off[3])
		d[4] = base + uint32(off[4])
		d[5] = base + uint32(off[5])
		d[6] = base + uint32(off[6])
		d[7] = base + uint32(off[7])
		return pos + int(compressCount8[mask])
	}
	for mask != 0 {
		tz := bits.TrailingZeros8(mask)
		out[pos] = base + uint32(tz)
		pos++
		mask &= mask - 1
	}
	return pos
}

func emitMask16U32(out []uint32, pos int, base uint32, mm uint16) int {
	if lo := uint8(mm); lo != 0 {
		pos = emitMask8U32(out, pos, base, lo)
	}
	if hi := uint8(mm >> 8); hi != 0 {
		pos = emitMask8U32(out, pos, base+8, hi)
	}
	return pos
}

func emitMask32U32(out []uint32, pos int, base uint32, mm uint32) int {
	if lo := uint16(mm); lo != 0 {
		pos = emitMask16U32(out, pos, base, lo)
	}
	if hi := uint16(mm >> 16); hi != 0 {
		pos = emitMask16U32(out, pos, base+16, hi)
	}
	return pos
}

func emitMask64U32(out []uint32, pos int, base uint32, mm uint64) int {
	if lo := uint32(mm); lo != 0 {
		pos = emitMask32U32(out, pos, base, lo)
	}
	if hi := uint32(mm >> 32); hi != 0 {
		pos = emitMask32U32(out, pos, base+32, hi)
	}
	return pos
}

func (ci *stripeColInfo) swarFilterAllNonNull(rows int, dst []uint32) []uint32 {
	if ci != nil {
		return ci.emitAllNonNull(dst)
	}
	out, pos := prepareU32Dst(dst, rows)
	for i := 0; i < rows; i++ {
		out[pos+i] = uint32(i)
	}
	return out[:pos+rows]
}

// swarFilterPacked evaluates lo <= code <= hi directly over bit-packed unsigned
// codes of width bw in {0, 1, 2, 4, 8} without unpacking integers.
// If maxValid < (1<<bw)-1, every code is fail-closed validated <= maxValid.
// Caller must pass len(packed) == packedByteLen(rows, bw) and lo <= hi.
// Returns handled=false for bw outside {0, 1, 2, 4, 8}.
func (ci *stripeColInfo) swarFilterPacked(
	packed []byte,
	rows, bw int,
	lo, hi, maxValid uint32,
	dst []uint32,
) ([]uint32, bool, error) {
	if rows == 0 || (ci != nil && ci.allNull) {
		return dst, true, nil
	}
	if lo > maxValid || lo > hi {
		return dst, true, nil
	}
	if hi > maxValid {
		hi = maxValid
	}
	hasNulls := ci != nil && ci.hasNulls
	if hasNulls && len(ci.nullData) < NullWords(rows)*8 {
		return dst, true, ErrCorruptStream
	}
	fullMax := uint32((1 << uint(bw)) - 1)
	checkOOB := bw > 0 && maxValid < fullMax

	switch bw {
	case 0:
		if lo == 0 {
			return ci.swarFilterAllNonNull(rows, dst), true, nil
		}
		return dst, true, nil

	case 1:
		if len(packed) < packedByteLen(rows, 1) {
			return dst, true, ErrCorruptStream
		}
		maskWord := func(word uint64) uint64 {
			if lo == 0 && hi == 1 {
				return ^uint64(0)
			}
			if lo == 0 {
				return ^word
			}
			return word
		}
		out, pos := prepareU32Dst(dst, rows)
		fullWords := rows >> 6
		for w := range fullWords {
			mask := maskWord(binary.LittleEndian.Uint64(packed[w*8 : w*8+8]))
			if hasNulls {
				mask &^= binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
			}
			if mask == 0 {
				continue
			}
			if mask == ^uint64(0) && pos+64 <= len(out) {
				base := uint32(w << 6)
				d := out[pos : pos+64 : pos+64]
				for k := range 64 {
					d[k] = base + uint32(k)
				}
				pos += 64
				continue
			}
			pos = emitMask64U32(out, pos, uint32(w<<6), mask)
		}
		if rem := rows & 63; rem != 0 {
			byteStart := fullWords * 8
			var word uint64
			for k := 0; k < 8 && byteStart+k < len(packed); k++ {
				word |= uint64(packed[byteStart+k]) << uint(k*8)
			}
			mask := maskWord(word) & ((uint64(1) << uint(rem)) - 1)
			if hasNulls {
				mask &^= binary.LittleEndian.Uint64(ci.nullData[fullWords*8 : fullWords*8+8])
			}
			if mask != 0 {
				pos = emitMask64U32(out, pos, uint32(fullWords<<6), mask)
			}
		}
		return out[:pos], true, nil

	case 2:
		if lo == 0 && hi == 3 && !checkOOB {
			return ci.swarFilterAllNonNull(rows, dst), true, nil
		}
		if len(packed) < packedByteLen(rows, 2) {
			return dst, true, ErrCorruptStream
		}
		out, pos := prepareU32Dst(dst, rows)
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
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB && swarOOB2(word, maxValid) {
				return out[:pos], true, ErrCorruptStream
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
			mm := compactEvenBits64(mask)
			if hasNulls {
				mm &^= uint32(binary.LittleEndian.Uint64(ci.nullData[(w>>1)*8:]) >> uint((w&1)*32))
			}
			if mm != 0 {
				pos = emitMask32U32(out, pos, uint32(w<<5), mm)
			}
		}
		for i := fullWords << 5; i < rows; i++ {
			c := uint32((packed[i>>2] >> uint((i&3)*2)) & 3)
			if c > maxValid {
				return out[:pos], true, ErrCorruptStream
			}
			if c >= lo && c <= hi && (!hasNulls || !ci.isNull(i)) {
				out[pos] = uint32(i)
				pos++
			}
		}
		return out[:pos], true, nil

	case 4, 8:
		is8 := bw == 8
		fullHi, shift, laneMask, loConst, hiConst, midConst := uint32(15), uint(4), uint32(0x0f), swarLo4, swarHi4, swarMid4
		if is8 {
			fullHi, shift, laneMask, loConst, hiConst, midConst = 255, 3, 0xff, swarLo8, swarHi8, swarMid8
		}
		if lo == 0 && hi == fullHi && !checkOOB {
			return ci.swarFilterAllNonNull(rows, dst), true, nil
		}
		if len(packed) < packedByteLen(rows, bw) {
			return dst, true, ErrCorruptStream
		}
		out, pos := prepareU32Dst(dst, rows)
		fullWords := rows >> shift
		limit := uint64(maxValid+1) * loConst
		limitLo := limit & midConst
		isEq := lo == hi
		eqBcast := uint64(lo) * loConst
		loBcast := uint64(lo) * loConst
		loBcastLo := loBcast & midConst
		hiP1 := uint64(hi+1) * loConst
		hiP1Lo := hiP1 & midConst
		checkLo, checkHi := lo > 0, hi < fullHi
		swarEq := swarEq4
		swarLt := swarLt4
		if is8 {
			swarEq = swarEq8
			swarLt = swarLt8
		}
		emitMask := func(pos int, base uint32, mask uint64, w int) int {
			if is8 {
				mm := compactByteHiBits64(mask)
				if hasNulls {
					mm &^= uint8(binary.LittleEndian.Uint64(ci.nullData[(w>>3)*8:]) >> uint((w&7)*8))
				}
				if mm != 0 {
					return emitMask8U32(out, pos, base, mm)
				}
				return pos
			}
			mm := compactNibbleHiBits64(mask)
			if hasNulls {
				mm &^= uint16(binary.LittleEndian.Uint64(ci.nullData[(w>>2)*8:]) >> uint((w&3)*16))
			}
			if mm != 0 {
				return emitMask16U32(out, pos, base, mm)
			}
			return pos
		}
		for w := range fullWords {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB && (swarLt(word, limit, limitLo)^hiConst) != 0 {
				return out[:pos], true, ErrCorruptStream
			}
			var mask uint64
			if isEq {
				mask = swarEq(word, eqBcast)
			} else {
				mask = hiConst
				if checkLo {
					mask &^= swarLt(word, loBcast, loBcastLo)
				}
				if checkHi {
					mask &= swarLt(word, hiP1, hiP1Lo)
				}
			}
			if mask != 0 {
				pos = emitMask(pos, uint32(w<<shift), mask, w)
			}
		}
		for i := fullWords << shift; i < rows; i++ {
			var c uint32
			if is8 {
				c = uint32(packed[i])
			} else {
				c = uint32(packed[i>>1]>>uint((i&1)*4)) & laneMask
			}
			if c > maxValid {
				return out[:pos], true, ErrCorruptStream
			}
			if c >= lo && c <= hi && (!hasNulls || !ci.isNull(i)) {
				out[pos] = uint32(i)
				pos++
			}
		}
		return out[:pos], true, nil

	default:
		return dst, false, nil
	}
}

// swarFilterPackedBitset evaluates arbitrary dictionary-code membership
// ((matchBits[c>>6] >> (c&63)) & 1) != 0 directly over bit-packed unsigned
// codes of width bw in {0, 1, 2, 4, 8} without unpacking to []uint32.
// Every code is fail-closed validated <= maxValid.
// Returns handled=false for bw outside {0, 1, 2, 4, 8}.
func (ci *stripeColInfo) swarFilterPackedBitset(
	packed []byte,
	rows, bw int,
	matchBits []uint64,
	maxValid uint32,
	dst []uint32,
) ([]uint32, bool, error) {
	if rows == 0 || (ci != nil && ci.allNull) || len(matchBits) == 0 {
		return dst, true, nil
	}
	hasNulls := ci != nil && ci.hasNulls
	if hasNulls && len(ci.nullData) < NullWords(rows)*8 {
		return dst, true, ErrCorruptStream
	}
	fullMax := uint32((1 << uint(bw)) - 1)
	checkOOB := bw > 0 && maxValid < fullMax

	switch bw {
	case 0:
		if matchBits[0]&1 != 0 {
			return ci.swarFilterAllNonNull(rows, dst), true, nil
		}
		return dst, true, nil

	case 1:
		if len(packed) < packedByteLen(rows, 1) {
			return dst, true, ErrCorruptStream
		}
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
				for k := 0; k < 8 && byteStart+k < len(packed); k++ {
					word |= uint64(packed[byteStart+k]) << uint(k*8)
				}
				if word&((uint64(1)<<uint(rem))-1) != 0 {
					return dst, true, ErrCorruptStream
				}
			}
			if m0&1 != 0 {
				return ci.swarFilterAllNonNull(rows, dst), true, nil
			}
			return dst, true, nil
		}
		switch m0 {
		case 0:
			return dst, true, nil
		case 1:
			return ci.swarFilterPacked(packed, rows, 1, 0, 0, maxValid, dst)
		case 2:
			return ci.swarFilterPacked(packed, rows, 1, 1, 1, maxValid, dst)
		default:
			return ci.swarFilterAllNonNull(rows, dst), true, nil
		}

	case 2:
		if len(packed) < packedByteLen(rows, 2) {
			return dst, true, ErrCorruptStream
		}
		m0 := matchBits[0] & 0xF
		if m0 == 0 && !checkOOB {
			return dst, true, nil
		}
		if m0 == 15 && !checkOOB {
			return ci.swarFilterAllNonNull(rows, dst), true, nil
		}
		// Any contiguous bit range delegates directly to swarFilterPacked.
		if m0 != 0 {
			lo2 := uint32(bits.TrailingZeros64(m0))
			hi2 := uint32(bits.Len64(m0) - 1)
			if uint64(bits.OnesCount64(m0)) == uint64(hi2-lo2+1) {
				return ci.swarFilterPacked(packed, rows, 2, lo2, hi2, maxValid, dst)
			}
		}
		// Exact branchless SWAR predicates for all remaining non-contiguous 2-bit masks:
		// 5={0,2}, 9={0,3}, 10={1,3}, 11={0,1,3}, 13={0,2,3}.
		out, pos := prepareU32Dst(dst, rows)
		fullWords := rows >> 5
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB && swarOOB2(word, maxValid) {
				return out[:pos], true, ErrCorruptStream
			}
			var mask uint64
			switch m0 {
			case 5: // {0,2}: low bit is 0
				mask = ^word & swarEven2
			case 10: // {1,3}: low bit is 1
				mask = word & swarEven2
			case 9: // {0,3}: low bit == high bit
				mask = ^(word ^ (word >> 1)) & swarEven2
			case 11: // {0,1,3}: code != 2
				mask = ^swarEq2(word, 2*swarEven2) & swarEven2
			case 13: // {0,2,3}: code != 1
				mask = ^swarEq2(word, swarEven2) & swarEven2
			}
			if mask == 0 {
				continue
			}
			mm := compactEvenBits64(mask)
			if hasNulls {
				mm &^= uint32(binary.LittleEndian.Uint64(ci.nullData[(w>>1)*8:]) >> uint((w&1)*32))
			}
			if mm != 0 {
				pos = emitMask32U32(out, pos, uint32(w<<5), mm)
			}
		}
		for i := fullWords << 5; i < rows; i++ {
			c := uint32((packed[i>>2] >> uint((i&3)*2)) & 3)
			if c > maxValid {
				return out[:pos], true, ErrCorruptStream
			}
			if (m0>>c)&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				out[pos] = uint32(i)
				pos++
			}
		}
		return out[:pos], true, nil

	case 4:
		if len(packed) < packedByteLen(rows, 4) {
			return dst, true, ErrCorruptStream
		}
		m0 := uint32(matchBits[0] & 0xFFFF)
		if m0 == 0 && !checkOOB {
			return dst, true, nil
		}
		out, pos := prepareU32Dst(dst, rows)
		fullWords := rows >> 4
		limit := uint64(maxValid+1) * swarLo4
		limitLo := limit & swarMid4
		for w := 0; w < fullWords; w++ {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB && (swarLt4(word, limit, limitLo)^swarHi4) != 0 {
				return out[:pos], true, ErrCorruptStream
			}
			// 16-nibble branchless bitset lookup split across two independent halves.
			lo8 := ((m0 >> (word & 15)) & 1) |
				(((m0 >> ((word >> 4) & 15)) & 1) << 1) |
				(((m0 >> ((word >> 8) & 15)) & 1) << 2) |
				(((m0 >> ((word >> 12) & 15)) & 1) << 3) |
				(((m0 >> ((word >> 16) & 15)) & 1) << 4) |
				(((m0 >> ((word >> 20) & 15)) & 1) << 5) |
				(((m0 >> ((word >> 24) & 15)) & 1) << 6) |
				(((m0 >> ((word >> 28) & 15)) & 1) << 7)
			hi8 := ((m0 >> ((word >> 32) & 15)) & 1) |
				(((m0 >> ((word >> 36) & 15)) & 1) << 1) |
				(((m0 >> ((word >> 40) & 15)) & 1) << 2) |
				(((m0 >> ((word >> 44) & 15)) & 1) << 3) |
				(((m0 >> ((word >> 48) & 15)) & 1) << 4) |
				(((m0 >> ((word >> 52) & 15)) & 1) << 5) |
				(((m0 >> ((word >> 56) & 15)) & 1) << 6) |
				(((m0 >> ((word >> 60) & 15)) & 1) << 7)
			mm := uint16(lo8 | (hi8 << 8))
			if hasNulls {
				mm &^= uint16(binary.LittleEndian.Uint64(ci.nullData[(w>>2)*8:]) >> uint((w&3)*16))
			}
			if mm != 0 {
				pos = emitMask16U32(out, pos, uint32(w<<4), mm)
			}
		}
		for i := fullWords << 4; i < rows; i++ {
			c := uint32((packed[i>>1] >> uint((i&1)*4)) & 0x0f)
			if c > maxValid {
				return out[:pos], true, ErrCorruptStream
			}
			if (m0>>c)&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				out[pos] = uint32(i)
				pos++
			}
		}
		return out[:pos], true, nil

	case 8:
		if len(packed) < rows {
			return dst, true, ErrCorruptStream
		}
		var mb [4]uint64
		copy(mb[:], matchBits)
		if (mb[0]|mb[1]|mb[2]|mb[3]) == 0 && !checkOOB {
			return dst, true, nil
		}
		out, pos := prepareU32Dst(dst, rows)
		m0 := mb[0]
		fullWords := rows >> 3
		limit := uint64(maxValid+1) * swarLo8
		limitLo := limit & swarMid8

		singleWord := maxValid < 64 && (mb[1]|mb[2]|mb[3]) == 0
		bit := func(b uint64) uint64 {
			if singleWord {
				return (m0 >> (b & 63)) & 1
			}
			return (mb[b>>6] >> (b & 63)) & 1
		}
		for w := range fullWords {
			word := binary.LittleEndian.Uint64(packed[w*8 : w*8+8])
			if checkOOB && (swarLt8(word, limit, limitLo)^swarHi8) != 0 {
				return out[:pos], true, ErrCorruptStream
			}
			mm := uint8(
				bit(word&0xff) |
					(bit((word>>8)&0xff) << 1) |
					(bit((word>>16)&0xff) << 2) |
					(bit((word>>24)&0xff) << 3) |
					(bit((word>>32)&0xff) << 4) |
					(bit((word>>40)&0xff) << 5) |
					(bit((word>>48)&0xff) << 6) |
					(bit(word>>56) << 7),
			)
			if hasNulls {
				mm &^= uint8(binary.LittleEndian.Uint64(ci.nullData[(w>>3)*8:]) >> uint((w&7)*8))
			}
			if mm != 0 {
				pos = emitMask8U32(out, pos, uint32(w<<3), mm)
			}
		}
		for i := fullWords << 3; i < rows; i++ {
			c := uint32(packed[i])
			if c > maxValid {
				return out[:pos], true, ErrCorruptStream
			}
			if (mb[c>>6]>>(c&63))&1 != 0 && (!hasNulls || !ci.isNull(i)) {
				out[pos] = uint32(i)
				pos++
			}
		}
		return out[:pos], true, nil

	default:
		return dst, false, nil
	}
}

// filterCodesBitsetU32 appends row indices in [rowLo, rowHi) where
// ((matchBits[c>>6] >> (c&63)) & 1) != 0 with 8-wide unrolled branchless
// bitset lookup and fail-closed c < dictCount validation.
func (ci *stripeColInfo) filterCodesBitsetU32(
	codes []uint32,
	rowLo, rowHi int,
	dictCount int,
	matchBits []uint64,
	dst []uint32,
) ([]uint32, error) {
	if rowLo >= rowHi {
		return dst, nil
	}
	if rowLo < 0 || rowHi > len(codes) || dictCount < 0 {
		return dst, ErrCorruptStream
	}
	if dictCount > 0 && len(matchBits) < NullWords(dictCount) {
		return dst, ErrCorruptStream
	}
	hasNulls := ci != nil && ci.hasNulls
	if hasNulls && len(ci.nullData) < NullWords(rowHi)*8 {
		return dst, ErrCorruptStream
	}
	out, pos := prepareU32Dst(dst, rowHi-rowLo)
	if dictCount == 0 {
		return out[:pos], ErrCorruptStream
	}
	dc := uint32(dictCount)
	small := dictCount <= 64
	var m0 uint64
	if small {
		m0 = matchBits[0]
	}
	hit := func(c uint32) uint64 {
		if small {
			return (m0 >> (c & 63)) & 1
		}
		return (matchBits[c>>6] >> (c & 63)) & 1
	}
	i := rowLo
	for ; i+8 <= rowHi; i += 8 {
		cw := codes[i : i+8 : i+8]
		c0, c1, c2, c3 := cw[0], cw[1], cw[2], cw[3]
		c4, c5, c6, c7 := cw[4], cw[5], cw[6], cw[7]
		if (c0 | c1 | c2 | c3 | c4 | c5 | c6 | c7) >= dc {
			if c0 >= dc || c1 >= dc || c2 >= dc || c3 >= dc || c4 >= dc || c5 >= dc || c6 >= dc || c7 >= dc {
				return out[:pos], ErrCorruptStream
			}
		}
		mm := uint8(hit(c0) | (hit(c1) << 1) | (hit(c2) << 2) | (hit(c3) << 3) |
			(hit(c4) << 4) | (hit(c5) << 5) | (hit(c6) << 6) | (hit(c7) << 7))
		if hasNulls {
			mm &^= uint8(binary.LittleEndian.Uint64(ci.nullData[(i>>6)*8:]) >> (uint(i) & 63))
		}
		if mm != 0 {
			pos = emitMask8U32(out, pos, uint32(i), mm)
		}
	}
	for ; i < rowHi; i++ {
		c := codes[i]
		if c >= dc {
			return out[:pos], ErrCorruptStream
		}
		if hit(c) != 0 && (!hasNulls || !ci.isNull(i)) {
			out[pos] = uint32(i)
			pos++
		}
	}
	return out[:pos], nil
}
