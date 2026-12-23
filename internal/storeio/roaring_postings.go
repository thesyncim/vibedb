package storeio

import (
	"encoding/binary"
	"errors"
	"math/bits"
)

// VRP1 is a zero-copy, fail-closed, pointer-free (noscan) hybrid Roaring + Run
// + Elias-Fano posting list format with Castagnoli CRC32C verification and
// SIMD-native bitmap/array/run/EF set operations.
//
// Header (20 bytes, little-endian):
//
//	magic("VRP1", 4B) | ver(u8=1) | flags(u8=0) | reserved(u16=0) |
//	chunkCount(u32) | totalCard(u64)
//
// Directory (chunkCount * 12 bytes, strictly ascending by key):
//
//	key(u16) | kind(u8: 0=Array, 1=Bitmap, 2=Run, 3=EliasFano) | reserved(u8=0) |
//	cardMinus1(u16) | elemCount(u16) | offset(u32)
//
// Payloads (contiguous, offset relative to payload start):
//   - Array:     elemCount * uint16 LE (strictly ascending, 1..4096)
//   - Bitmap:    1024 * uint64 LE (8192 bytes, popcount == cardMinus1+1)
//   - Run:       elemCount * (start:u16 LE, lenMinus1:u16 LE) (1..2048 non-adjacent runs)
//   - EliasFano: [lowBits:u8][0:u8][highByteLen:u16 LE][lowPacked][highUnary]
//     (canonical lowBits = 16 - bits.Len32(card-1), card <= 4096)
//
// Trailer (4 bytes, LE): Castagnoli CRC32C over header + directory + payloads.
const (
	vrpMagic0   = 'V'
	vrpMagic1   = 'R'
	vrpMagic2   = 'P'
	vrpMagic3   = '1'
	vrpVersion  = 1
	vrpHdrLen   = 20
	vrpDirLen   = 12
	vrpCRCLen   = 4
	vrpMaxArr   = 4096
	vrpMaxRuns  = 2048
	vrpBmpBytes = 8192
	vrpBmpWords = 1024
	vrpEFHdrLen = 4
)

// RoaringKind identifies the adaptive container encoding of one 64K chunk.
type RoaringKind uint8

const (
	RoaringArray     RoaringKind = 0
	RoaringBitmap    RoaringKind = 1
	RoaringRun       RoaringKind = 2
	RoaringEliasFano RoaringKind = 3
)

// ErrVRP1Corrupt is returned when a VRP1 posting list fails header, CRC32C,
// directory, or container invariant validation.
var ErrVRP1Corrupt = errors.New("storeio: corrupt VRP1 roaring posting list")

// RoaringView is a zero-copy, 100% pointer-free (aside from slice headers)
// validated view over a serialized VRP1 posting list. All query and set ops
// read directly out of raw with zero heap allocations warm.
type RoaringView struct {
	raw        []byte
	dir        []byte
	payload    []byte
	chunkCount uint32
	totalCard  uint64
}

// Count returns the exact total number of set document IDs in the posting list.
func (v *RoaringView) Count() uint64 { return v.totalCard }

// Chunks returns the number of 64K containers in the posting list.
func (v *RoaringView) Chunks() int { return int(v.chunkCount) }

// Bytes returns the total serialized VRP1 byte size.
func (v *RoaringView) Bytes() int { return len(v.raw) }

// Raw returns the underlying validated VRP1 bytes.
func (v *RoaringView) Raw() []byte { return v.raw }

// ContainerKind returns the container kind for chunk index i.
func (v *RoaringView) ContainerKind(i int) RoaringKind {
	return RoaringKind(v.dir[i*vrpDirLen+2])
}

// RoaringScratch holds reusable pointer-free scratch buffers so Build, And, Or,
// AndNot, CountAnd, and AppendIDs execute at 0 B/op, 0 allocs/op warm.
type RoaringScratch struct {
	arrBuf     []uint16
	arrBufB    []uint16
	runsBuf    []uint32 // packed (start | lenMinus1<<16)
	bmpBuf     [vrpBmpBytes]byte
	arrOut     []uint16
	runsOut    []uint32
	bmpOut     [vrpBmpBytes]byte
	efBuf      []byte
	dirBuf     []byte
	payloadBuf []byte
	chunkIDs   []uint16
}

func (sc *RoaringScratch) ensureBuilder() {
	if cap(sc.arrBuf) < vrpMaxArr {
		sc.arrBuf = make([]uint16, 0, vrpMaxArr)
	}
	if cap(sc.arrBufB) < vrpMaxArr {
		sc.arrBufB = make([]uint16, 0, vrpMaxArr)
	}
	if cap(sc.runsBuf) < vrpMaxRuns+1 {
		sc.runsBuf = make([]uint32, 0, vrpMaxRuns+1)
	}
	if cap(sc.arrOut) < vrpMaxArr {
		sc.arrOut = make([]uint16, 0, vrpMaxArr)
	}
	if cap(sc.runsOut) < vrpMaxRuns+1 {
		sc.runsOut = make([]uint32, 0, vrpMaxRuns+1)
	}
	if cap(sc.chunkIDs) < 65536 {
		sc.chunkIDs = make([]uint16, 0, 65536)
	}
}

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
			for accBits >= 8 {
				lowData[pos] = byte(acc)
				pos++
				acc >>= 8
				accBits -= 8
			}
		}
		hi := int(uint32(v) >> lowBits)
		bitPos := i + hi
		highData[bitPos>>3] |= 1 << (uint(bitPos) & 7)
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
	var acc uint64
	var accBits uint
	pos := 0
	dst = dst[:card]
	oneIdx := 0
	wi := 0
	for wi*8+8 <= len(highData) && oneIdx < card {
		w := binary.LittleEndian.Uint64(highData[wi*8:])
		base := wi * 64
		for w != 0 && oneIdx < card {
			tz := bits.TrailingZeros64(w)
			hi := uint16((base + tz - oneIdx) << lowBits)
			var lo uint16
			if lowBits > 0 {
				if accBits < lowBits {
					if pos+8 <= len(lowData) {
						acc |= binary.LittleEndian.Uint64(lowData[pos:]) << accBits
						consumed := (64 - accBits) >> 3
						pos += int(consumed)
						accBits += consumed << 3
					} else {
						for accBits < lowBits && pos < len(lowData) {
							acc |= uint64(lowData[pos]) << accBits
							accBits += 8
							pos++
						}
					}
				}
				lo = uint16(acc & loMask)
				if accBits >= lowBits {
					acc >>= lowBits
					accBits -= lowBits
				} else {
					acc = 0
					accBits = 0
				}
			}
			dst[oneIdx] = hi | lo
			oneIdx++
			w &= w - 1
		}
		wi++
	}
	for bp := wi * 64; bp < len(highData)*8 && oneIdx < card; bp++ {
		if (highData[bp>>3]>>(uint(bp)&7))&1 != 0 {
			hi := uint16((bp - oneIdx) << lowBits)
			var lo uint16
			if lowBits > 0 {
				if accBits < lowBits {
					if pos+8 <= len(lowData) {
						acc |= binary.LittleEndian.Uint64(lowData[pos:]) << accBits
						consumed := (64 - accBits) >> 3
						pos += int(consumed)
						accBits += consumed << 3
					} else {
						for accBits < lowBits && pos < len(lowData) {
							acc |= uint64(lowData[pos]) << accBits
							accBits += 8
							pos++
						}
					}
				}
				lo = uint16(acc & loMask)
				if accBits >= lowBits {
					acc >>= lowBits
					accBits -= lowBits
				} else {
					acc = 0
					accBits = 0
				}
			}
			dst[oneIdx] = hi | lo
			oneIdx++
		}
	}
	return dst[:oneIdx]
}

// efScatterIntoBitmap decodes a verified Elias-Fano 16-bit container directly
// into an 8 KiB bitmap in a single rolling 64-bit pass (0 heap allocs, zero
// intermediate uint16 scratch round-trip).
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
	var acc uint64
	var accBits uint
	pos := 0
	oneIdx := 0
	wi := 0
	for wi*8+8 <= len(highData) && oneIdx < card {
		w := binary.LittleEndian.Uint64(highData[wi*8:])
		base := wi * 64
		for w != 0 && oneIdx < card {
			tz := bits.TrailingZeros64(w)
			hi := uint32(base+tz-oneIdx) << lowBits
			var lo uint32
			if lowBits > 0 {
				if accBits < lowBits {
					if pos+8 <= len(lowData) {
						acc |= binary.LittleEndian.Uint64(lowData[pos:]) << accBits
						consumed := (64 - accBits) >> 3
						pos += int(consumed)
						accBits += consumed << 3
					} else {
						for accBits < lowBits && pos < len(lowData) {
							acc |= uint64(lowData[pos]) << accBits
							accBits += 8
							pos++
						}
					}
				}
				lo = uint32(acc & loMask)
				if accBits >= lowBits {
					acc >>= lowBits
					accBits -= lowBits
				} else {
					acc = 0
					accBits = 0
				}
			}
			val := hi | lo
			if val < 65536 {
				dst[val>>3] |= 1 << (val & 7)
			}
			oneIdx++
			w &= w - 1
		}
		wi++
	}
	for bp := wi * 64; bp < len(highData)*8 && oneIdx < card; bp++ {
		if (highData[bp>>3]>>(uint(bp)&7))&1 != 0 {
			hi := uint32(bp-oneIdx) << lowBits
			var lo uint32
			if lowBits > 0 {
				if accBits < lowBits {
					if pos+8 <= len(lowData) {
						acc |= binary.LittleEndian.Uint64(lowData[pos:]) << accBits
						consumed := (64 - accBits) >> 3
						pos += int(consumed)
						accBits += consumed << 3
					} else {
						for accBits < lowBits && pos < len(lowData) {
							acc |= uint64(lowData[pos]) << accBits
							accBits += 8
							pos++
						}
					}
				}
				lo = uint32(acc & loMask)
				if accBits >= lowBits {
					acc >>= lowBits
					accBits -= lowBits
				} else {
					acc = 0
					accBits = 0
				}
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
	loBitsA := dA[0]
	loBytesA := (cardA*int(loBitsA) + 7) >> 3
	lowA := dA[vrpEFHdrLen : vrpEFHdrLen+loBytesA]
	highA := dA[vrpEFHdrLen+loBytesA:]
	loBitsB := dB[0]
	loBytesB := (cardB*int(loBitsB) + 7) >> 3
	lowB := dB[vrpEFHdrLen : vrpEFHdrLen+loBytesB]
	highB := dB[vrpEFHdrLen+loBytesB:]

	// If lowBits match (common for equal-density chunks), compare directly in
	// (hi, lo) space without unpacking low bits unless hi buckets match!
	if loBitsA == loBitsB {
		loBits := uint(loBitsA)
		loMask := uint16((uint64(1) << loBits) - 1)
		nWA := len(highA) >> 3
		nWB := len(highB) >> 3
		var wA, wB uint64
		var wiA, wiB int
		if nWA > 0 {
			wA = binary.LittleEndian.Uint64(highA[0:8])
		} else {
			for k := range len(highA) {
				wA |= uint64(highA[k]) << (uint(k) * 8)
			}
			nWA = 1
		}
		if nWB > 0 {
			wB = binary.LittleEndian.Uint64(highB[0:8])
		} else {
			for k := range len(highB) {
				wB |= uint64(highB[k]) << (uint(k) * 8)
			}
			nWB = 1
		}
		var ia, ib, cnt int
		var hiA, hiB int
		advanceA := true
		advanceB := true
		for ia < cardA && ib < cardB {
			if advanceA {
				for wA == 0 {
					wiA++
					if wiA < nWA {
						wA = binary.LittleEndian.Uint64(highA[wiA*8:])
					} else if wiA*8 < len(highA) {
						off := wiA * 8
						for k := 0; off+k < len(highA); k++ {
							wA |= uint64(highA[off+k]) << (uint(k) * 8)
						}
						if wA == 0 {
							return cnt
						}
						break
					} else {
						return cnt
					}
				}
				tz := bits.TrailingZeros64(wA)
				wA &= wA - 1
				hiA = wiA*64 + tz - ia
				advanceA = false
			}
			if advanceB {
				for wB == 0 {
					wiB++
					if wiB < nWB {
						wB = binary.LittleEndian.Uint64(highB[wiB*8:])
					} else if wiB*8 < len(highB) {
						off := wiB * 8
						for k := 0; off+k < len(highB); k++ {
							wB |= uint64(highB[off+k]) << (uint(k) * 8)
						}
						if wB == 0 {
							return cnt
						}
						break
					} else {
						return cnt
					}
				}
				tz := bits.TrailingZeros64(wB)
				wB &= wB - 1
				hiB = wiB*64 + tz - ib
				advanceB = false
			}
			if hiA < hiB {
				ia++
				advanceA = true
				continue
			}
			if hiB < hiA {
				ib++
				advanceB = true
				continue
			}
			// Bucket match: inline lowBits unpack (fast 8B load when in bounds).
			var loA, loB uint16
			if loBits > 0 {
				bitA := uint(ia) * loBits
				offA := int(bitA >> 3)
				shA := bitA & 7
				if offA+8 <= len(lowA) {
					loA = uint16(binary.LittleEndian.Uint64(lowA[offA:])>>shA) & loMask
				} else {
					loA = efUnpackLowAt(lowA, ia, loBitsA)
				}
				bitB := uint(ib) * loBits
				offB := int(bitB >> 3)
				shB := bitB & 7
				if offB+8 <= len(lowB) {
					loB = uint16(binary.LittleEndian.Uint64(lowB[offB:])>>shB) & loMask
				} else {
					loB = efUnpackLowAt(lowB, ib, loBitsB)
				}
			}
			if loA < loB {
				ia++
				advanceA = true
			} else if loB < loA {
				ib++
				advanceB = true
			} else {
				cnt++
				ia++
				ib++
				advanceA = true
				advanceB = true
			}
		}
		return cnt
	}

	// Differing lowBits: decode directly to uint16 slices & intersect without copying to []byte.
	var bufA, bufB [vrpMaxArr]uint16
	a := efDecodeInto(bufA[:], dA, cardA)
	b := efDecodeInto(bufB[:], dB, cardB)
	return intersectU16SlicesCount(a, b)
}

func intersectU16SlicesCount(a, b []uint16) int {
	cnt, ia, ib := 0, 0, 0
	for ia < len(a) && ib < len(b) {
		if a[ia] < b[ib] {
			ia++
		} else if b[ib] < a[ia] {
			ib++
		} else {
			cnt++
			ia++
			ib++
		}
	}
	return cnt
}

func efToBytes(dst []byte, vals []uint16) []byte {
	dst = dst[:0]
	for _, v := range vals {
		dst = binary.LittleEndian.AppendUint16(dst, v)
	}
	return dst
}

// BuildVRP1Into constructs a VRP1 posting list from sorted (duplicates allowed)
// uint32 document IDs, automatically picking the strictly smallest container
// (Run vs EliasFano vs Array vs Bitmap) for each 64K chunk. Zero allocations once warm.
func BuildVRP1Into(dst []byte, ids []uint32, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]

	var chunkCount uint32
	var totalCard uint64
	i := 0
	for i < len(ids) {
		key := uint16(ids[i] >> 16)
		vals := sc.chunkIDs[:0]
		var prev uint32
		hasPrev := false
		for i < len(ids) && uint16(ids[i]>>16) == key {
			id := ids[i]
			i++
			if hasPrev && id < prev {
				return dst, errors.New("storeio: BuildVRP1Into input not sorted")
			}
			if hasPrev && id == prev {
				continue
			}
			vals = append(vals, uint16(id))
			prev = id
			hasPrev = true
		}
		sc.chunkIDs = vals
		totalCard += uint64(len(vals))
		chunkCount++
		sc.appendOptimalFromSorted(key, vals)
	}
	return finalizeVRP1(dst, chunkCount, totalCard, sc.dirBuf, sc.payloadBuf), nil
}

func (sc *RoaringScratch) appendOptimalFromSorted(key uint16, vals []uint16) {
	card := len(vals)
	runs := sc.runsBuf[:0]
	rStart := vals[0]
	rEnd := rStart
	canRun := true
	for _, v := range vals[1:] {
		if v == rEnd+1 {
			rEnd = v
			continue
		}
		if len(runs) >= vrpMaxRuns {
			canRun = false
			break
		}
		runs = append(runs, uint32(rStart)|uint32(rEnd-rStart)<<16)
		rStart, rEnd = v, v
	}
	if canRun {
		if len(runs) >= vrpMaxRuns {
			canRun = false
		} else {
			runs = append(runs, uint32(rStart)|uint32(rEnd-rStart)<<16)
		}
	}
	sc.runsBuf = runs

	// Pick strictly smallest among Bitmap, Array, EliasFano, and Run.
	bestKind := RoaringBitmap
	bestBytes := vrpBmpBytes
	if card <= vrpMaxArr {
		arrBytes := card * 2
		if arrBytes <= bestBytes {
			bestKind = RoaringArray
			bestBytes = arrBytes
		}
		_, _, _, efBytes := efByteSizes(card, efLowBits(card))
		if efBytes < bestBytes {
			bestKind = RoaringEliasFano
			bestBytes = efBytes
		}
	}
	if canRun {
		runBytes := len(runs) * 4
		if runBytes < bestBytes {
			bestKind = RoaringRun
		}
	}

	off := uint32(len(sc.payloadBuf))
	switch bestKind {
	case RoaringRun:
		for _, r := range runs {
			sc.payloadBuf = binary.LittleEndian.AppendUint32(sc.payloadBuf, r)
		}
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringRun, uint16(card-1), uint16(len(runs)), off)
	case RoaringEliasFano:
		sc.payloadBuf = efEncodeInto(sc.payloadBuf, vals)
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringEliasFano, uint16(card-1), 0, off)
	case RoaringArray:
		for _, v := range vals {
			sc.payloadBuf = binary.LittleEndian.AppendUint16(sc.payloadBuf, v)
		}
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringArray, uint16(card-1), uint16(card), off)
	case RoaringBitmap:
		clear(sc.bmpBuf[:])
		for _, v := range vals {
			sc.bmpBuf[v>>3] |= 1 << (v & 7)
		}
		sc.payloadBuf = append(sc.payloadBuf, sc.bmpBuf[:]...)
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringBitmap, uint16(card-1), 0, off)
	}
}

func appendVRP1Dir(dst []byte, key uint16, kind RoaringKind, cardMinus1, elemCount uint16, off uint32) []byte {
	var e [vrpDirLen]byte
	binary.LittleEndian.PutUint16(e[0:2], key)
	e[2] = byte(kind)
	e[3] = 0
	binary.LittleEndian.PutUint16(e[4:6], cardMinus1)
	binary.LittleEndian.PutUint16(e[6:8], elemCount)
	binary.LittleEndian.PutUint32(e[8:12], off)
	return append(dst, e[:]...)
}

func finalizeVRP1(dst []byte, chunkCount uint32, totalCard uint64, dir, payload []byte) []byte {
	start := len(dst)
	var hdr [vrpHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vrpMagic0, vrpMagic1, vrpMagic2, vrpMagic3
	hdr[4] = vrpVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], 0)
	binary.LittleEndian.PutUint32(hdr[8:12], chunkCount)
	binary.LittleEndian.PutUint64(hdr[12:20], totalCard)
	dst = append(dst, hdr[:]...)
	dst = append(dst, dir...)
	dst = append(dst, payload...)
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc)
}

// OpenVRP1Into validates CRC32C, header, directory, and container invariants
// strictly (fail-closed) and populates dst with zero heap allocations.
func OpenVRP1Into(src []byte, dst *RoaringView) error {
	if dst == nil || len(src) < vrpHdrLen+vrpCRCLen {
		return ErrVRP1Corrupt
	}
	payloadEnd := len(src) - vrpCRCLen
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	if PageChecksum(src[:payloadEnd]) != wantCRC {
		return ErrVRP1Corrupt
	}
	if src[0] != vrpMagic0 || src[1] != vrpMagic1 || src[2] != vrpMagic2 || src[3] != vrpMagic3 ||
		src[4] != vrpVersion || src[5] != 0 || binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return ErrVRP1Corrupt
	}
	chunkCount := binary.LittleEndian.Uint32(src[8:12])
	totalCard := binary.LittleEndian.Uint64(src[12:20])
	if chunkCount > 65536 {
		return ErrVRP1Corrupt
	}
	dirBytes := int(chunkCount) * vrpDirLen
	if payloadEnd-vrpHdrLen < dirBytes {
		return ErrVRP1Corrupt
	}
	dir := src[vrpHdrLen : vrpHdrLen+dirBytes]
	payload := src[vrpHdrLen+dirBytes : payloadEnd]

	var sumCard uint64
	var curOff uint32
	for i := range int(chunkCount) {
		e := dir[i*vrpDirLen : (i+1)*vrpDirLen]
		key := binary.LittleEndian.Uint16(e[0:2])
		if i > 0 {
			prevKey := binary.LittleEndian.Uint16(dir[(i-1)*vrpDirLen : (i-1)*vrpDirLen+2])
			if key <= prevKey {
				return ErrVRP1Corrupt
			}
		}
		kind := RoaringKind(e[2])
		if e[3] != 0 {
			return ErrVRP1Corrupt
		}
		card := uint32(binary.LittleEndian.Uint16(e[4:6])) + 1
		elemCount := uint32(binary.LittleEndian.Uint16(e[6:8]))
		off := binary.LittleEndian.Uint32(e[8:12])
		if off != curOff {
			return ErrVRP1Corrupt
		}
		var byteLen uint32
		switch kind {
		case RoaringArray:
			if elemCount == 0 || elemCount > vrpMaxArr || elemCount != card {
				return ErrVRP1Corrupt
			}
			byteLen = elemCount * 2
			if uint64(off)+uint64(byteLen) > uint64(len(payload)) {
				return ErrVRP1Corrupt
			}
			c := payload[off : off+byteLen]
			for j := 1; j < int(elemCount); j++ {
				if binary.LittleEndian.Uint16(c[j*2:]) <= binary.LittleEndian.Uint16(c[(j-1)*2:]) {
					return ErrVRP1Corrupt
				}
			}
		case RoaringBitmap:
			if elemCount != 0 {
				return ErrVRP1Corrupt
			}
			byteLen = vrpBmpBytes
			if uint64(off)+uint64(byteLen) > uint64(len(payload)) {
				return ErrVRP1Corrupt
			}
			if uint32(rpBitmapPopCount(payload[off:off+vrpBmpBytes])) != card {
				return ErrVRP1Corrupt
			}
		case RoaringRun:
			if elemCount == 0 || elemCount > vrpMaxRuns {
				return ErrVRP1Corrupt
			}
			byteLen = elemCount * 4
			if uint64(off)+uint64(byteLen) > uint64(len(payload)) {
				return ErrVRP1Corrupt
			}
			c := payload[off : off+byteLen]
			var runCard uint32
			var prevEnd uint32
			for j := range int(elemCount) {
				rs := uint32(binary.LittleEndian.Uint16(c[j*4:]))
				rl := uint32(binary.LittleEndian.Uint16(c[j*4+2:]))
				if rs+rl > 0xffff {
					return ErrVRP1Corrupt
				}
				if j > 0 && rs <= prevEnd+1 {
					return ErrVRP1Corrupt
				}
				prevEnd = rs + rl
				runCard += rl + 1
			}
			if runCard != card {
				return ErrVRP1Corrupt
			}
		case RoaringEliasFano:
			if elemCount != 0 || card > vrpMaxArr {
				return ErrVRP1Corrupt
			}
			var endOff uint32
			if i+1 < int(chunkCount) {
				endOff = binary.LittleEndian.Uint32(dir[(i+1)*vrpDirLen+8 : (i+1)*vrpDirLen+12])
			} else {
				endOff = uint32(len(payload))
			}
			if endOff < off || uint64(endOff) > uint64(len(payload)) {
				return ErrVRP1Corrupt
			}
			byteLen = endOff - off
			if !efValidate(payload[off:endOff], int(card)) {
				return ErrVRP1Corrupt
			}
		default:
			return ErrVRP1Corrupt
		}
		curOff += byteLen
		sumCard += uint64(card)
	}
	if int(curOff) != len(payload) || sumCard != totalCard {
		return ErrVRP1Corrupt
	}
	dst.raw = src
	dst.dir = dir
	dst.payload = payload
	dst.chunkCount = chunkCount
	dst.totalCard = totalCard
	return nil
}

func (v *RoaringView) chunkMeta(i int) (key uint16, kind RoaringKind, card uint32, elemCount uint16, data []byte) {
	e := v.dir[i*vrpDirLen : (i+1)*vrpDirLen]
	key = binary.LittleEndian.Uint16(e[0:2])
	kind = RoaringKind(e[2])
	card = uint32(binary.LittleEndian.Uint16(e[4:6])) + 1
	elemCount = binary.LittleEndian.Uint16(e[6:8])
	off := binary.LittleEndian.Uint32(e[8:12])
	var end uint32
	if i+1 < int(v.chunkCount) {
		end = binary.LittleEndian.Uint32(v.dir[(i+1)*vrpDirLen+8 : (i+1)*vrpDirLen+12])
	} else {
		end = uint32(len(v.payload))
	}
	return key, kind, card, elemCount, v.payload[off:end]
}

func (v *RoaringView) findChunk(key uint16) int {
	lo, hi := 0, int(v.chunkCount)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mk := binary.LittleEndian.Uint16(v.dir[mid*vrpDirLen : mid*vrpDirLen+2])
		if mk < key {
			lo = mid + 1
		} else if mk > key {
			hi = mid
		} else {
			return mid
		}
	}
	return -1
}

// Contains reports whether id is present directly on zero-copy VRP1 bytes.
func (v *RoaringView) Contains(id uint32) bool {
	if v == nil || v.chunkCount == 0 {
		return false
	}
	idx := v.findChunk(uint16(id >> 16))
	if idx < 0 {
		return false
	}
	_, kind, card, elemCount, data := v.chunkMeta(idx)
	x := uint16(id)
	switch kind {
	case RoaringArray:
		return rpArrayContainsU16(data, int(elemCount), x)
	case RoaringBitmap:
		return (data[x>>3]>>(x&7))&1 != 0
	case RoaringRun:
		return runContainsU16(data, int(elemCount), x)
	case RoaringEliasFano:
		return efContainsU16(data, int(card), x)
	default:
		return false
	}
}

func runContainsU16(data []byte, n int, x uint16) bool {
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		s := binary.LittleEndian.Uint16(data[mid*4:])
		l := binary.LittleEndian.Uint16(data[mid*4+2:])
		if x < s {
			hi = mid
		} else if x > s+l {
			lo = mid + 1
		} else {
			return true
		}
	}
	return false
}

// AppendIDsInto appends all set document IDs in strictly ascending order to dst.
func (v *RoaringView) AppendIDsInto(dst []uint32) []uint32 {
	if v == nil || v.chunkCount == 0 {
		return dst
	}
	var efTmp [vrpMaxArr]uint16
	for i := range int(v.chunkCount) {
		key, kind, card, elemCount, data := v.chunkMeta(i)
		high := uint32(key) << 16
		switch kind {
		case RoaringArray:
			for j := range int(elemCount) {
				dst = append(dst, high|uint32(binary.LittleEndian.Uint16(data[j*2:])))
			}
		case RoaringBitmap:
			for wi := range vrpBmpWords {
				w := binary.LittleEndian.Uint64(data[wi*8:])
				base := high | uint32(wi<<6)
				for w != 0 {
					tz := bits.TrailingZeros64(w)
					dst = append(dst, base|uint32(tz))
					w &= w - 1
				}
			}
		case RoaringRun:
			for j := range int(elemCount) {
				rs := uint32(binary.LittleEndian.Uint16(data[j*4:]))
				rl := uint32(binary.LittleEndian.Uint16(data[j*4+2:]))
				for k := range rl + 1 {
					dst = append(dst, high|(rs+k))
				}
			}
		case RoaringEliasFano:
			vals := efDecodeInto(efTmp[:], data, int(card))
			for _, v := range vals {
				dst = append(dst, high|uint32(v))
			}
		}
	}
	return dst
}

// CountAnd returns the exact cardinality of (a ∩ b) with zero output buffer
// and zero heap allocations (ideal for SELECT COUNT(*) WHERE a=X AND b=Y).
func CountAnd(a, b *RoaringView) uint64 {
	if a == nil || b == nil || a.chunkCount == 0 || b.chunkCount == 0 {
		return 0
	}
	var total uint64
	var efA, efB [vrpMaxArr]uint16
	var rawA, rawB [vrpMaxArr * 2]byte
	ia, ib := 0, 0
	na, nb := int(a.chunkCount), int(b.chunkCount)
	for ia < na && ib < nb {
		ka := binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:])
		kb := binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:])
		if ka < kb {
			ia++
			continue
		}
		if kb < ka {
			ib++
			continue
		}
		_, kindA, cardA, nA, dataA := a.chunkMeta(ia)
		_, kindB, cardB, nB, dataB := b.chunkMeta(ib)
		if kindA == RoaringEliasFano && kindB == RoaringEliasFano {
			total += uint64(efAndCount(dataA, int(cardA), dataB, int(cardB)))
			ia++
			ib++
			continue
		}
		iNA, iNB := int(nA), int(nB)
		if kindA == RoaringEliasFano {
			vals := efDecodeInto(efA[:], dataA, int(cardA))
			dataA = efToBytes(rawA[:0], vals)
			kindA = RoaringArray
			iNA = len(vals)
		}
		if kindB == RoaringEliasFano {
			vals := efDecodeInto(efB[:], dataB, int(cardB))
			dataB = efToBytes(rawB[:0], vals)
			kindB = RoaringArray
			iNB = len(vals)
		}
		total += uint64(containerAndCount(kindA, iNA, dataA, kindB, iNB, dataB))
		ia++
		ib++
	}
	return total
}

func containerAndCount(kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA > kB {
		kA, kB = kB, kA
		nA, nB = nB, nA
		dA, dB = dB, dA
	}
	switch {
	case kA == RoaringArray && kB == RoaringArray:
		return rpArrayAndCountU16(dA, nA, dB, nB)
	case kA == RoaringArray && kB == RoaringBitmap:
		cnt := 0
		for i := range nA {
			x := binary.LittleEndian.Uint16(dA[i*2:])
			cnt += int((dB[x>>3] >> (x & 7)) & 1)
		}
		return cnt
	case kA == RoaringArray && kB == RoaringRun:
		return arrayRunAndCount(dA, nA, dB, nB)
	case kA == RoaringBitmap && kB == RoaringBitmap:
		return rpBitmapAndCount(dA, dB)
	case kA == RoaringBitmap && kB == RoaringRun:
		return bitmapRunAndCount(dA, dB, nB)
	case kA == RoaringRun && kB == RoaringRun:
		return runRunAndCount(dA, nA, dB, nB)
	default:
		return 0
	}
}

func arrayRunAndCount(arr []byte, nA int, runs []byte, nR int) int {
	cnt, ir := 0, 0
	for ia := range nA {
		x := binary.LittleEndian.Uint16(arr[ia*2:])
		for ir < nR {
			rs := binary.LittleEndian.Uint16(runs[ir*4:])
			re := rs + binary.LittleEndian.Uint16(runs[ir*4+2:])
			if re < x {
				ir++
				continue
			}
			if rs <= x {
				cnt++
			}
			break
		}
		if ir >= nR {
			break
		}
	}
	return cnt
}

func bitmapRunAndCount(bmp []byte, runs []byte, nR int) int {
	cnt := 0
	for i := range nR {
		rs := uint32(binary.LittleEndian.Uint16(runs[i*4:]))
		re := rs + uint32(binary.LittleEndian.Uint16(runs[i*4+2:]))
		cnt += bitmapRangePopCount(bmp, rs, re)
	}
	return cnt
}

func bitmapRangePopCount(bmp []byte, s, e uint32) int {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		return bits.OnesCount64(binary.LittleEndian.Uint64(bmp[w0*8:]) & m0 & m1)
	}
	cnt := bits.OnesCount64(binary.LittleEndian.Uint64(bmp[w0*8:]) & m0)
	for wi := w0 + 1; wi < w1; wi++ {
		cnt += bits.OnesCount64(binary.LittleEndian.Uint64(bmp[wi*8:]))
	}
	cnt += bits.OnesCount64(binary.LittleEndian.Uint64(bmp[w1*8:]) & m1)
	return cnt
}

func runRunAndCount(a []byte, nA int, b []byte, nB int) int {
	cnt, ia, ib := 0, 0, 0
	for ia < nA && ib < nB {
		sa := uint32(binary.LittleEndian.Uint16(a[ia*4:]))
		ea := sa + uint32(binary.LittleEndian.Uint16(a[ia*4+2:]))
		sb := uint32(binary.LittleEndian.Uint16(b[ib*4:]))
		eb := sb + uint32(binary.LittleEndian.Uint16(b[ib*4+2:]))
		if sa <= eb && sb <= ea {
			lo := max(sa, sb)
			hi := min(ea, eb)
			cnt += int(hi - lo + 1)
		}
		if ea < eb {
			ia++
		} else {
			ib++
		}
	}
	return cnt
}

// AndInto writes the CRC32C-checked VRP1 encoding of (a ∩ b) into dst.
func AndInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]
	if a == nil || b == nil || a.chunkCount == 0 || b.chunkCount == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	var rawA, rawB [vrpMaxArr * 2]byte
	var chunks uint32
	var total uint64
	ia, ib := 0, 0
	na, nb := int(a.chunkCount), int(b.chunkCount)
	for ia < na && ib < nb {
		ka := binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:])
		kb := binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:])
		if ka < kb {
			ia++
			continue
		}
		if kb < ka {
			ib++
			continue
		}
		_, kA, cA, nA, dA := a.chunkMeta(ia)
		_, kB, cB, nB, dB := b.chunkMeta(ib)
		iNA, iNB := int(nA), int(nB)
		if kA == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			dA = efToBytes(rawA[:0], vals)
			kA = RoaringArray
			iNA = len(vals)
		}
		if kB == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			dB = efToBytes(rawB[:0], vals)
			kB = RoaringArray
			iNB = len(vals)
		}
		card := sc.emitContainerAnd(ka, kA, iNA, dA, kB, iNB, dB)
		if card > 0 {
			chunks++
			total += uint64(card)
		}
		ia++
		ib++
	}
	return finalizeVRP1(dst, chunks, total, sc.dirBuf, sc.payloadBuf), nil
}

// OrInto writes the CRC32C-checked VRP1 encoding of (a ∪ b) into dst.
func OrInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]
	var rawA, rawB [vrpMaxArr * 2]byte
	var chunks uint32
	var total uint64
	ia, ib := 0, 0
	na, nb := 0, 0
	if a != nil {
		na = int(a.chunkCount)
	}
	if b != nil {
		nb = int(b.chunkCount)
	}
	for ia < na || ib < nb {
		if ib >= nb || (ia < na && binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:]) < binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:])) {
			k, kind, card, elem, data := a.chunkMeta(ia)
			sc.copyContainer(k, kind, card, elem, data)
			chunks++
			total += uint64(card)
			ia++
			continue
		}
		if ia >= na || binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:]) < binary.LittleEndian.Uint16(a.dir[ia*vrpDirLen:]) {
			k, kind, card, elem, data := b.chunkMeta(ib)
			sc.copyContainer(k, kind, card, elem, data)
			chunks++
			total += uint64(card)
			ib++
			continue
		}
		ka, kA, cA, nA, dA := a.chunkMeta(ia)
		_, kB, cB, nB, dB := b.chunkMeta(ib)
		iNA, iNB := int(nA), int(nB)
		if kA == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			dA = efToBytes(rawA[:0], vals)
			kA = RoaringArray
			iNA = len(vals)
		}
		if kB == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			dB = efToBytes(rawB[:0], vals)
			kB = RoaringArray
			iNB = len(vals)
		}
		card := sc.emitContainerOr(ka, kA, iNA, dA, kB, iNB, dB)
		if card > 0 {
			chunks++
			total += uint64(card)
		}
		ia++
		ib++
	}
	return finalizeVRP1(dst, chunks, total, sc.dirBuf, sc.payloadBuf), nil
}

// AndNotInto writes the CRC32C-checked VRP1 encoding of (a \ b) into dst.
func AndNotInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	if sc == nil {
		sc = &RoaringScratch{}
	}
	sc.ensureBuilder()
	sc.dirBuf = sc.dirBuf[:0]
	sc.payloadBuf = sc.payloadBuf[:0]
	if a == nil || a.chunkCount == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	var rawA, rawB [vrpMaxArr * 2]byte
	var chunks uint32
	var total uint64
	ia, ib := 0, 0
	na, nb := int(a.chunkCount), 0
	if b != nil {
		nb = int(b.chunkCount)
	}
	for ia < na {
		ka, kA, cA, nA, dA := a.chunkMeta(ia)
		for ib < nb && binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:]) < ka {
			ib++
		}
		if ib >= nb || binary.LittleEndian.Uint16(b.dir[ib*vrpDirLen:]) > ka {
			sc.copyContainer(ka, kA, cA, nA, dA)
			chunks++
			total += uint64(cA)
			ia++
			continue
		}
		_, kB, cB, nB, dB := b.chunkMeta(ib)
		iNA, iNB := int(nA), int(nB)
		if kA == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBuf[:], dA, int(cA))
			dA = efToBytes(rawA[:0], vals)
			kA = RoaringArray
			iNA = len(vals)
		}
		if kB == RoaringEliasFano {
			vals := efDecodeInto(sc.arrBufB[:], dB, int(cB))
			dB = efToBytes(rawB[:0], vals)
			kB = RoaringArray
			iNB = len(vals)
		}
		card := sc.emitContainerAndNot(ka, kA, iNA, dA, kB, iNB, dB)
		if card > 0 {
			chunks++
			total += uint64(card)
		}
		ia++
		ib++
	}
	return finalizeVRP1(dst, chunks, total, sc.dirBuf, sc.payloadBuf), nil
}

func (sc *RoaringScratch) copyContainer(key uint16, kind RoaringKind, card uint32, elemCount uint16, data []byte) {
	off := uint32(len(sc.payloadBuf))
	sc.payloadBuf = append(sc.payloadBuf, data...)
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, kind, uint16(card-1), elemCount, off)
}

func (sc *RoaringScratch) emitContainerAnd(key uint16, kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA > kB {
		kA, kB = kB, kA
		nA, nB = nB, nA
		dA, dB = dB, dA
	}
	switch {
	case kA == RoaringArray && kB == RoaringArray:
		out := rpArrayAndU16Into(sc.arrOut[:0], dA, nA, dB, nB)
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	case kA == RoaringArray && kB == RoaringBitmap:
		out := sc.arrOut[:0]
		for i := range nA {
			x := binary.LittleEndian.Uint16(dA[i*2:])
			if (dB[x>>3]>>(x&7))&1 != 0 {
				out = append(out, x)
			}
		}
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	case kA == RoaringArray && kB == RoaringRun:
		out := sc.arrOut[:0]
		ir := 0
		for i := range nA {
			x := binary.LittleEndian.Uint16(dA[i*2:])
			for ir < nB {
				rs := binary.LittleEndian.Uint16(dB[ir*4:])
				re := rs + binary.LittleEndian.Uint16(dB[ir*4+2:])
				if re < x {
					ir++
					continue
				}
				if rs <= x {
					out = append(out, x)
				}
				break
			}
			if ir >= nB {
				break
			}
		}
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	case kA == RoaringBitmap && kB == RoaringBitmap:
		card := rpBitmapAndInto(sc.bmpOut[:], dA, dB)
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	case kA == RoaringBitmap && kB == RoaringRun:
		clear(sc.bmpOut[:])
		card := 0
		for i := range nB {
			rs := uint32(binary.LittleEndian.Uint16(dB[i*4:]))
			re := rs + uint32(binary.LittleEndian.Uint16(dB[i*4+2:]))
			card += copyBitmapRange(sc.bmpOut[:], dA, rs, re)
		}
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	case kA == RoaringRun && kB == RoaringRun:
		runs := sc.runsOut[:0]
		card := 0
		ia, ib := 0, 0
		for ia < nA && ib < nB {
			sa := uint32(binary.LittleEndian.Uint16(dA[ia*4:]))
			ea := sa + uint32(binary.LittleEndian.Uint16(dA[ia*4+2:]))
			sb := uint32(binary.LittleEndian.Uint16(dB[ib*4:]))
			eb := sb + uint32(binary.LittleEndian.Uint16(dB[ib*4+2:]))
			if sa <= eb && sb <= ea {
				lo := max(sa, sb)
				hi := min(ea, eb)
				runs = append(runs, lo|((hi-lo)<<16))
				card += int(hi - lo + 1)
			}
			if ea < eb {
				ia++
			} else {
				ib++
			}
		}
		sc.runsOut = runs
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromRuns(key, runs, card)
		return card
	}
	return 0
}

func (sc *RoaringScratch) emitContainerOr(key uint16, kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA == RoaringBitmap && kB == RoaringBitmap {
		card := rpBitmapOrInto(sc.bmpOut[:], dA, dB)
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	}
	if kA == RoaringRun && kB == RoaringRun {
		runs := sc.runsOut[:0]
		card := 0
		ia, ib := 0, 0
		var curS, curE uint32
		hasCur := false
		push := func(s, e uint32) {
			if !hasCur {
				curS, curE, hasCur = s, e, true
				return
			}
			if s <= curE+1 {
				if e > curE {
					curE = e
				}
				return
			}
			runs = append(runs, curS|((curE-curS)<<16))
			card += int(curE - curS + 1)
			curS, curE = s, e
		}
		for ia < nA || ib < nB {
			var s, e uint32
			if ib >= nB || (ia < nA && binary.LittleEndian.Uint16(dA[ia*4:]) <= binary.LittleEndian.Uint16(dB[ib*4:])) {
				s = uint32(binary.LittleEndian.Uint16(dA[ia*4:]))
				e = s + uint32(binary.LittleEndian.Uint16(dA[ia*4+2:]))
				ia++
			} else {
				s = uint32(binary.LittleEndian.Uint16(dB[ib*4:]))
				e = s + uint32(binary.LittleEndian.Uint16(dB[ib*4+2:]))
				ib++
			}
			push(s, e)
		}
		if hasCur {
			runs = append(runs, curS|((curE-curS)<<16))
			card += int(curE - curS + 1)
		}
		sc.runsOut = runs
		sc.emitOptimalFromRuns(key, runs, card)
		return card
	}
	clear(sc.bmpOut[:])
	orIntoBitmap(sc.bmpOut[:], kA, nA, dA)
	orIntoBitmap(sc.bmpOut[:], kB, nB, dB)
	card := rpBitmapPopCount(sc.bmpOut[:])
	sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
	return card
}

func (sc *RoaringScratch) emitContainerAndNot(key uint16, kA RoaringKind, nA int, dA []byte, kB RoaringKind, nB int, dB []byte) int {
	if kA == RoaringBitmap && kB == RoaringBitmap {
		card := rpBitmapAndNotInto(sc.bmpOut[:], dA, dB)
		if card == 0 {
			return 0
		}
		sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
		return card
	}
	if kA == RoaringArray && kB == RoaringArray {
		out := sc.arrOut[:0]
		ia, ib := 0, 0
		for ia < nA {
			va := binary.LittleEndian.Uint16(dA[ia*2:])
			for ib < nB && binary.LittleEndian.Uint16(dB[ib*2:]) < va {
				ib++
			}
			if ib >= nB || binary.LittleEndian.Uint16(dB[ib*2:]) != va {
				out = append(out, va)
			}
			ia++
		}
		sc.arrOut = out
		if len(out) == 0 {
			return 0
		}
		sc.emitOptimalFromArray(key, out)
		return len(out)
	}
	clear(sc.bmpOut[:])
	orIntoBitmap(sc.bmpOut[:], kA, nA, dA)
	andNotFromBitmap(sc.bmpOut[:], kB, nB, dB)
	card := rpBitmapPopCount(sc.bmpOut[:])
	if card == 0 {
		return 0
	}
	sc.emitOptimalFromBitmap(key, sc.bmpOut[:], card)
	return card
}

func orIntoBitmap(dst []byte, k RoaringKind, n int, d []byte) {
	switch k {
	case RoaringBitmap:
		rpBitmapOrInto(dst, dst, d)
	case RoaringArray:
		for i := range n {
			x := binary.LittleEndian.Uint16(d[i*2:])
			dst[x>>3] |= 1 << (x & 7)
		}
	case RoaringRun:
		for i := range n {
			rs := uint32(binary.LittleEndian.Uint16(d[i*4:]))
			re := rs + uint32(binary.LittleEndian.Uint16(d[i*4+2:]))
			setBitmapRange(dst, rs, re)
		}
	}
}

func andNotFromBitmap(dst []byte, k RoaringKind, n int, d []byte) {
	switch k {
	case RoaringBitmap:
		rpBitmapAndNotInto(dst, dst, d)
	case RoaringArray:
		for i := range n {
			x := binary.LittleEndian.Uint16(d[i*2:])
			dst[x>>3] &^= 1 << (x & 7)
		}
	case RoaringRun:
		for i := range n {
			rs := uint32(binary.LittleEndian.Uint16(d[i*4:]))
			re := rs + uint32(binary.LittleEndian.Uint16(d[i*4+2:]))
			clearBitmapRange(dst, rs, re)
		}
	}
}

func setBitmapRange(dst []byte, s, e uint32) {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		v := binary.LittleEndian.Uint64(dst[w0*8:]) | (m0 & m1)
		binary.LittleEndian.PutUint64(dst[w0*8:], v)
		return
	}
	binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])|m0)
	for wi := w0 + 1; wi < w1; wi++ {
		binary.LittleEndian.PutUint64(dst[wi*8:], ^uint64(0))
	}
	binary.LittleEndian.PutUint64(dst[w1*8:], binary.LittleEndian.Uint64(dst[w1*8:])|m1)
}

func clearBitmapRange(dst []byte, s, e uint32) {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		v := binary.LittleEndian.Uint64(dst[w0*8:]) &^ (m0 & m1)
		binary.LittleEndian.PutUint64(dst[w0*8:], v)
		return
	}
	binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])&^m0)
	for wi := w0 + 1; wi < w1; wi++ {
		binary.LittleEndian.PutUint64(dst[wi*8:], 0)
	}
	binary.LittleEndian.PutUint64(dst[w1*8:], binary.LittleEndian.Uint64(dst[w1*8:])&^m1)
}

func copyBitmapRange(dst, src []byte, s, e uint32) int {
	w0, w1 := int(s>>6), int(e>>6)
	m0 := ^uint64(0) << (s & 63)
	m1 := ^uint64(0) >> (63 - (e & 63))
	if w0 == w1 {
		v := binary.LittleEndian.Uint64(src[w0*8:]) & m0 & m1
		binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])|v)
		return bits.OnesCount64(v)
	}
	cnt := 0
	v := binary.LittleEndian.Uint64(src[w0*8:]) & m0
	binary.LittleEndian.PutUint64(dst[w0*8:], binary.LittleEndian.Uint64(dst[w0*8:])|v)
	cnt += bits.OnesCount64(v)
	for wi := w0 + 1; wi < w1; wi++ {
		w := binary.LittleEndian.Uint64(src[wi*8:])
		binary.LittleEndian.PutUint64(dst[wi*8:], w)
		cnt += bits.OnesCount64(w)
	}
	v = binary.LittleEndian.Uint64(src[w1*8:]) & m1
	binary.LittleEndian.PutUint64(dst[w1*8:], binary.LittleEndian.Uint64(dst[w1*8:])|v)
	cnt += bits.OnesCount64(v)
	return cnt
}

func (sc *RoaringScratch) emitOptimalFromArray(key uint16, vals []uint16) {
	card := len(vals)
	_, _, _, efBytes := efByteSizes(card, efLowBits(card))
	off := uint32(len(sc.payloadBuf))
	if efBytes < card*2 {
		sc.payloadBuf = efEncodeInto(sc.payloadBuf, vals)
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringEliasFano, uint16(card-1), 0, off)
		return
	}
	for _, v := range vals {
		sc.payloadBuf = binary.LittleEndian.AppendUint16(sc.payloadBuf, v)
	}
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringArray, uint16(card-1), uint16(card), off)
}

func (sc *RoaringScratch) emitOptimalFromRuns(key uint16, runs []uint32, card int) {
	runBytes := len(runs) * 4
	if card <= vrpMaxArr {
		_, _, _, efBytes := efByteSizes(card, efLowBits(card))
		best := min(card*2, vrpBmpBytes, efBytes)
		if best < runBytes {
			vals := sc.arrBuf[:0]
			for _, r := range runs {
				rs := uint16(r)
				rl := uint16(r >> 16)
				for k := uint16(0); k <= rl; k++ {
					vals = append(vals, rs+k)
					if rs+k == 0xffff {
						break
					}
				}
			}
			sc.arrBuf = vals
			sc.emitOptimalFromArray(key, vals)
			return
		}
	}
	if len(runs) <= vrpMaxRuns && runBytes <= vrpBmpBytes {
		off := uint32(len(sc.payloadBuf))
		for _, r := range runs {
			sc.payloadBuf = binary.LittleEndian.AppendUint32(sc.payloadBuf, r)
		}
		sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringRun, uint16(card-1), uint16(len(runs)), off)
		return
	}
	clear(sc.bmpOut[:])
	for _, r := range runs {
		rs := r & 0xffff
		re := rs + (r >> 16)
		setBitmapRange(sc.bmpOut[:], rs, re)
	}
	off := uint32(len(sc.payloadBuf))
	sc.payloadBuf = append(sc.payloadBuf, sc.bmpOut[:]...)
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringBitmap, uint16(card-1), 0, off)
}

func (sc *RoaringScratch) emitOptimalFromBitmap(key uint16, bmp []byte, card int) {
	if card <= vrpMaxArr {
		vals := sc.arrBuf[:0]
		for wi := range vrpBmpWords {
			w := binary.LittleEndian.Uint64(bmp[wi*8:])
			base := uint16(wi << 6)
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				vals = append(vals, base|uint16(tz))
				w &= w - 1
			}
		}
		sc.arrBuf = vals
		sc.emitOptimalFromArray(key, vals)
		return
	}
	off := uint32(len(sc.payloadBuf))
	sc.payloadBuf = append(sc.payloadBuf, bmp...)
	sc.dirBuf = appendVRP1Dir(sc.dirBuf, key, RoaringBitmap, uint16(card-1), 0, off)
}

// --- Shared scalar helpers (used on nosimd and as tails / skewed gallop) ---

func rpBitmapPopCountScalar(b []byte) int {
	total := 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		total += bits.OnesCount64(binary.LittleEndian.Uint64(b[i:]))
	}
	return total
}

func rpBitmapAndCountScalar(a, b []byte) int {
	total := 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		total += bits.OnesCount64(binary.LittleEndian.Uint64(a[i:]) & binary.LittleEndian.Uint64(b[i:]))
	}
	return total
}

func rpBitmapAndIntoScalar(dst, a, b []byte) int {
	total := 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		v := binary.LittleEndian.Uint64(a[i:]) & binary.LittleEndian.Uint64(b[i:])
		binary.LittleEndian.PutUint64(dst[i:], v)
		total += bits.OnesCount64(v)
	}
	return total
}

func rpBitmapOrIntoScalar(dst, a, b []byte) int {
	total := 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		v := binary.LittleEndian.Uint64(a[i:]) | binary.LittleEndian.Uint64(b[i:])
		binary.LittleEndian.PutUint64(dst[i:], v)
		total += bits.OnesCount64(v)
	}
	return total
}

func rpBitmapAndNotIntoScalar(dst, a, b []byte) int {
	total := 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		v := binary.LittleEndian.Uint64(a[i:]) &^ binary.LittleEndian.Uint64(b[i:])
		binary.LittleEndian.PutUint64(dst[i:], v)
		total += bits.OnesCount64(v)
	}
	return total
}

func rpArrayContainsBinaryU16(data []byte, n int, x uint16) bool {
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		v := binary.LittleEndian.Uint16(data[mid*2:])
		if v < x {
			lo = mid + 1
		} else if v > x {
			hi = mid
		} else {
			return true
		}
	}
	return false
}

func rpGallopU16(data []byte, pos, n int, target uint16) int {
	if pos >= n || binary.LittleEndian.Uint16(data[pos*2:]) >= target {
		return pos
	}
	step := 1
	hi := pos + step
	for hi < n && binary.LittleEndian.Uint16(data[hi*2:]) < target {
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
		if binary.LittleEndian.Uint16(data[mid*2:]) < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func rpArrayAndCountScalar(a []byte, nA int, b []byte, nB int) int {
	if nA > nB {
		a, b = b, a
		nA, nB = nB, nA
	}
	cnt := 0
	if nA*8 < nB {
		pos := 0
		for i := range nA {
			va := binary.LittleEndian.Uint16(a[i*2:])
			pos = rpGallopU16(b, pos, nB, va)
			if pos >= nB {
				break
			}
			if binary.LittleEndian.Uint16(b[pos*2:]) == va {
				cnt++
				pos++
			}
		}
		return cnt
	}
	ia, ib := 0, 0
	for ia < nA && ib < nB {
		va := binary.LittleEndian.Uint16(a[ia*2:])
		vb := binary.LittleEndian.Uint16(b[ib*2:])
		if va < vb {
			ia++
		} else if vb < va {
			ib++
		} else {
			cnt++
			ia++
			ib++
		}
	}
	return cnt
}

func rpArrayAndU16IntoScalar(dst []uint16, a []byte, nA int, b []byte, nB int) []uint16 {
	if nA > nB {
		a, b = b, a
		nA, nB = nB, nA
	}
	if nA*8 < nB {
		pos := 0
		for i := range nA {
			va := binary.LittleEndian.Uint16(a[i*2:])
			pos = rpGallopU16(b, pos, nB, va)
			if pos >= nB {
				break
			}
			if binary.LittleEndian.Uint16(b[pos*2:]) == va {
				dst = append(dst, va)
				pos++
			}
		}
		return dst
	}
	ia, ib := 0, 0
	for ia < nA && ib < nB {
		va := binary.LittleEndian.Uint16(a[ia*2:])
		vb := binary.LittleEndian.Uint16(b[ib*2:])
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
