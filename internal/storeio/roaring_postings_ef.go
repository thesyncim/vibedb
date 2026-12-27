package storeio

import (
	"encoding/binary"
	"math/bits"
)

// --- Elias-Fano 16-bit chunk encoding (optimal for sparse <= 4,096 docs/64K) ---

func efLowBits(card int) uint8 {
	if card <= 1 {
		return 16
	}
	return uint8(16 - bits.Len32(uint32(card-1)))
}

func efByteSizes(card int, lowBits uint8) (lowBytes, highBits, highBytes, totalBytes int) {
	totalLowBits := card * int(lowBits)
	lowBytes = (totalLowBits + 7) >> 3
	numBuckets := 65536 >> lowBits
	highBits = card + numBuckets
	highBytes = (highBits + 7) >> 3
	totalBytes = vrpEFHdrLen + lowBytes + highBytes
	return lowBytes, highBits, highBytes, totalBytes
}

func efEncodeInto(dst []byte, vals []uint16) []byte {
	card := len(vals)
	lowBits := efLowBits(card)
	lowBytes, _, highBytes, totalBytes := efByteSizes(card, lowBits)
	start := len(dst)
	if cap(dst)-start < totalBytes {
		grown := make([]byte, start+totalBytes)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+totalBytes]
	}
	out := dst[start : start+totalBytes]
	clear(out)
	out[0] = lowBits
	out[1] = 0
	binary.LittleEndian.PutUint16(out[2:4], uint16(highBytes))

	lowData := out[vrpEFHdrLen : vrpEFHdrLen+lowBytes]
	highData := out[vrpEFHdrLen+lowBytes:]
	loMask := uint32((uint64(1) << lowBits) - 1)
	w := uint(lowBits)
	var acc uint64
	var accBits uint
	pos := 0
	for i, v := range vals {
		lo := uint32(v) & loMask
		if w > 0 {
			acc |= uint64(lo) << accBits
			accBits += w
			if accBits >= 32 {
				if pos+4 <= len(lowData) {
					binary.LittleEndian.PutUint32(lowData[pos:], uint32(acc))
					pos += 4
					acc >>= 32
					accBits -= 32
				} else {
					for accBits >= 8 {
						lowData[pos] = byte(acc)
						pos++
						acc >>= 8
						accBits -= 8
					}
				}
			}
		}
		hi := int(uint32(v) >> lowBits)
		bitPos := i + hi
		highData[bitPos>>3] |= 1 << (uint(bitPos) & 7)
	}
	for accBits >= 8 {
		lowData[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		lowData[pos] = byte(acc)
	}
	return dst
}

func efUnpackLowAt(lowData []byte, idx int, lowBits uint8) uint16 {
	if lowBits == 0 {
		return 0
	}
	bitOff := uint64(idx) * uint64(lowBits)
	byteOff := int(bitOff >> 3)
	shift := uint(bitOff & 7)
	var v uint64
	if byteOff+8 <= len(lowData) {
		v = binary.LittleEndian.Uint64(lowData[byteOff:]) >> shift
	} else {
		for k := 0; byteOff+k < len(lowData) && k < 8; k++ {
			v |= uint64(lowData[byteOff+k]) << (uint(k) * 8)
		}
		v >>= shift
	}
	if shift+uint(lowBits) > 64 && byteOff+8 < len(lowData) {
		v |= uint64(lowData[byteOff+8]) << (64 - shift)
	}
	return uint16(v & ((uint64(1) << lowBits) - 1))
}

func efValidate(c []byte, card int) bool {
	if card <= 0 || card > vrpMaxArr || len(c) < vrpEFHdrLen {
		return false
	}
	lowBits := c[0]
	if lowBits != efLowBits(card) || c[1] != 0 {
		return false
	}
	lowBytes, highBits, highBytes, totalBytes := efByteSizes(card, lowBits)
	if int(binary.LittleEndian.Uint16(c[2:4])) != highBytes || len(c) != totalBytes {
		return false
	}
	lowData := c[vrpEFHdrLen : vrpEFHdrLen+lowBytes]
	highData := c[vrpEFHdrLen+lowBytes:]
	if rem := (card * int(lowBits)) & 7; rem != 0 {
		if lowData[lowBytes-1]&^byte((1<<rem)-1) != 0 {
			return false
		}
	}
	if rem := highBits & 7; rem != 0 {
		if highData[highBytes-1]&^byte((1<<rem)-1) != 0 {
			return false
		}
	}
	numBuckets := 65536 >> lowBits
	ones := 0
	var prev uint32
	hasPrev := false
	for bp := range highBits {
		if (highData[bp>>3]>>(uint(bp)&7))&1 == 0 {
			continue
		}
		if ones >= card {
			return false
		}
		hi := uint32(bp - ones)
		if int(hi) >= numBuckets {
			return false
		}
		val := (hi << lowBits) | uint32(efUnpackLowAt(lowData, ones, lowBits))
		if val > 0xffff || (hasPrev && val <= prev) {
			return false
		}
		prev = val
		hasPrev = true
		ones++
	}
	return ones == card
}

func efContainsU16(data []byte, card int, x uint16) bool {
	lowBits := data[0]
	lowBytes := (card*int(lowBits) + 7) >> 3
	lowData := data[vrpEFHdrLen : vrpEFHdrLen+lowBytes]
	highData := data[vrpEFHdrLen+lowBytes:]
	targetHi := int(uint32(x) >> lowBits)
	targetLo := x & uint16((uint32(1)<<lowBits)-1)

	// Skip targetHi zero-bits in highData to locate bucket start.
	bitPos := 0
	if targetHi > 0 {
		zerosLeft := targetHi
		wi := 0
		for wi*8+8 <= len(highData) {
			w := binary.LittleEndian.Uint64(highData[wi*8:])
			z := bits.OnesCount64(^w)
			if z >= zerosLeft {
				inv := ^w
				for zerosLeft > 1 {
					inv &= inv - 1
					zerosLeft--
				}
				bitPos = wi*64 + bits.TrailingZeros64(inv) + 1
				zerosLeft = 0
				break
			}
			zerosLeft -= z
			wi++
		}
		if zerosLeft > 0 {
			for bp := wi * 64; bp < len(highData)*8; bp++ {
				if (highData[bp>>3]>>(uint(bp)&7))&1 == 0 {
					zerosLeft--
					if zerosLeft == 0 {
						bitPos = bp + 1
						break
					}
				}
			}
			if zerosLeft > 0 {
				return false
			}
		}
	}

	oneIdx := bitPos - targetHi
	highBitCap := len(highData) * 8
	for bitPos < highBitCap && oneIdx < card {
		if (highData[bitPos>>3]>>(uint(bitPos)&7))&1 == 0 {
			return false
		}
		lo := efUnpackLowAt(lowData, oneIdx, lowBits)
		if lo == targetLo {
			return true
		}
		if lo > targetLo {
			return false
		}
		oneIdx++
		bitPos++
	}
	return false
}

func efDecodeInto(dst []uint16, data []byte, card int) []uint16 {
	if card <= 0 || card > vrpMaxArr || len(data) < vrpEFHdrLen {
		return dst[:0]
	}
	lowBits := uint(data[0])
	if lowBits > 16 {
		return dst[:0]
	}
	lowBytes := (card*int(lowBits) + 7) >> 3
	if vrpEFHdrLen+lowBytes > len(data) {
		return dst[:0]
	}
	lowData := data[vrpEFHdrLen : vrpEFHdrLen+lowBytes]
	highData := data[vrpEFHdrLen+lowBytes:]
	loMask := uint64((uint32(1) << lowBits) - 1)
	lowLen := len(lowData)
	dst = dst[:card]
	oneIdx := 0
	bitOff := uint(0)
	wi := 0
	for wi*8+8 <= len(highData) && oneIdx < card {
		w := binary.LittleEndian.Uint64(highData[wi*8:])
		base := wi * 64
		if lowBits == 0 {
			for w != 0 && oneIdx < card {
				tz := bits.TrailingZeros64(w)
				dst[oneIdx] = uint16(base + tz - oneIdx)
				oneIdx++
				w &= w - 1
			}
		} else {
			for w != 0 && oneIdx < card {
				tz := bits.TrailingZeros64(w)
				hi := uint16((base + tz - oneIdx) << lowBits)
				pos := int(bitOff >> 3)
				var lo uint16
				if pos+8 <= lowLen {
					lo = uint16((binary.LittleEndian.Uint64(lowData[pos:]) >> (bitOff & 7)) & loMask)
				} else {
					lo = efUnpackLowAt(lowData, oneIdx, uint8(lowBits))
				}
				dst[oneIdx] = hi | lo
				bitOff += lowBits
				oneIdx++
				w &= w - 1
			}
		}
		wi++
	}
	for bp := wi * 64; bp < len(highData)*8 && oneIdx < card; bp++ {
		if (highData[bp>>3]>>(uint(bp)&7))&1 != 0 {
			hi := uint16((bp - oneIdx) << lowBits)
			var lo uint16
			if lowBits > 0 {
				pos := int(bitOff >> 3)
				if pos+8 <= lowLen {
					lo = uint16((binary.LittleEndian.Uint64(lowData[pos:]) >> (bitOff & 7)) & loMask)
				} else {
					lo = efUnpackLowAt(lowData, oneIdx, uint8(lowBits))
				}
				bitOff += lowBits
			}
			dst[oneIdx] = hi | lo
			oneIdx++
		}
	}
	return dst[:oneIdx]
}

// efScatterIntoBitmap decodes a verified Elias-Fano 16-bit container directly
// into an 8 KiB bitmap using independent 64-bit low-bit loads (0 heap allocs,
// zero intermediate uint16 scratch round-trip).
func efScatterIntoBitmap(dst *[8192]byte, data []byte, card int) {
	clear(dst[:])
	if card <= 0 || card > vrpMaxArr || len(data) < vrpEFHdrLen {
		return
	}
	lowBits := uint(data[0])
	if lowBits > 16 {
		return
	}
	lowBytes := (card*int(lowBits) + 7) >> 3
	if vrpEFHdrLen+lowBytes > len(data) {
		return
	}
	lowData := data[vrpEFHdrLen : vrpEFHdrLen+lowBytes]
	highData := data[vrpEFHdrLen+lowBytes:]
	loMask := uint64((uint32(1) << lowBits) - 1)
	lowLen := len(lowData)
	oneIdx := 0
	bitOff := uint(0)
	wi := 0
	for wi*8+8 <= len(highData) && oneIdx < card {
		w := binary.LittleEndian.Uint64(highData[wi*8:])
		base := wi * 64
		if lowBits == 0 {
			for w != 0 && oneIdx < card {
				tz := bits.TrailingZeros64(w)
				val := uint32(base + tz - oneIdx)
				if val < 65536 {
					dst[val>>3] |= 1 << (val & 7)
				}
				oneIdx++
				w &= w - 1
			}
		} else {
			for w != 0 && oneIdx < card {
				tz := bits.TrailingZeros64(w)
				hi := uint32(base+tz-oneIdx) << lowBits
				pos := int(bitOff >> 3)
				var lo uint32
				if pos+8 <= lowLen {
					lo = uint32((binary.LittleEndian.Uint64(lowData[pos:]) >> (bitOff & 7)) & loMask)
				} else {
					lo = uint32(efUnpackLowAt(lowData, oneIdx, uint8(lowBits)))
				}
				val := hi | lo
				if val < 65536 {
					dst[val>>3] |= 1 << (val & 7)
				}
				bitOff += lowBits
				oneIdx++
				w &= w - 1
			}
		}
		wi++
	}
	for bp := wi * 64; bp < len(highData)*8 && oneIdx < card; bp++ {
		if (highData[bp>>3]>>(uint(bp)&7))&1 != 0 {
			hi := uint32(bp-oneIdx) << lowBits
			var lo uint32
			if lowBits > 0 {
				pos := int(bitOff >> 3)
				if pos+8 <= lowLen {
					lo = uint32((binary.LittleEndian.Uint64(lowData[pos:]) >> (bitOff & 7)) & loMask)
				} else {
					lo = uint32(efUnpackLowAt(lowData, oneIdx, uint8(lowBits)))
				}
				bitOff += lowBits
			}
			val := hi | lo
			if val < 65536 {
				dst[val>>3] |= 1 << (val & 7)
			}
			oneIdx++
		}
	}
}

func efAndCount(dA []byte, cardA int, dB []byte, cardB int) int {
	var bufA, bufB [vrpMaxArr]uint16
	a := efDecodeInto(bufA[:], dA, cardA)
	b := efDecodeInto(bufB[:], dB, cardB)
	return intersectU16SlicesCount(a, b)
}

func gallopU16Slice(data []uint16, pos, n int, target uint16) int {
	if pos >= n || data[pos] >= target {
		return pos
	}
	step := 1
	hi := pos + step
	for hi < n && data[hi] < target {
		pos = hi
		step <<= 1
		hi = pos + step
	}
	if hi > n {
		hi = n
	}
	lo := pos + 1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if data[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func intersectU16SlicesCount(a, b []uint16) int {
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(a)*8 < len(b) {
		cnt, pos := 0, 0
		for _, va := range a {
			pos = gallopU16Slice(b, pos, len(b), va)
			if pos >= len(b) {
				break
			}
			if b[pos] == va {
				cnt++
				pos++
			}
		}
		return cnt
	}
	cnt, ia, ib := 0, 0, 0
	for ia < len(a) && ib < len(b) {
		va, vb := a[ia], b[ib]
		if va == vb {
			cnt++
		}
		if va <= vb {
			ia++
		}
		if vb <= va {
			ib++
		}
	}
	return cnt
}

func intersectU16SlicesInto(dst, a, b []uint16) []uint16 {
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(a)*8 < len(b) {
		pos := 0
		for _, va := range a {
			pos = gallopU16Slice(b, pos, len(b), va)
			if pos >= len(b) {
				break
			}
			if b[pos] == va {
				dst = append(dst, va)
				pos++
			}
		}
		return dst
	}
	ia, ib := 0, 0
	for ia < len(a) && ib < len(b) {
		va, vb := a[ia], b[ib]
		if va < vb {
			ia++
		} else if vb < va {
			ib++
		} else {
			dst = append(dst, va)
			ia++
			ib++
		}
	}
	return dst
}

func efToBytes(dst []byte, vals []uint16) []byte {
	dst = dst[:0]
	for _, v := range vals {
		dst = binary.LittleEndian.AppendUint16(dst, v)
	}
	return dst
}
