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

func parseVRP1Header(src []byte) (dir, payload []byte, chunkCount uint32, totalCard uint64, err error) {
	if len(src) < vrpHdrLen+vrpCRCLen {
		return nil, nil, 0, 0, ErrVRP1Corrupt
	}
	payloadEnd := len(src) - vrpCRCLen
	chunkCount = binary.LittleEndian.Uint32(src[8:12])
	totalCard = binary.LittleEndian.Uint64(src[12:20])
	if chunkCount > 65536 {
		return nil, nil, 0, 0, ErrVRP1Corrupt
	}
	dirBytes := int(chunkCount) * vrpDirLen
	if payloadEnd-vrpHdrLen < dirBytes {
		return nil, nil, 0, 0, ErrVRP1Corrupt
	}
	return src[vrpHdrLen : vrpHdrLen+dirBytes], src[vrpHdrLen+dirBytes : payloadEnd], chunkCount, totalCard, nil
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
	dir, payload, chunkCount, totalCard, err := parseVRP1Header(src)
	if err != nil {
		return err
	}
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return ErrVRP1Corrupt
	}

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

const (
	rpScalarAnd = iota
	rpScalarOr
	rpScalarAndNot
)

func rpBitmapBinScalar(dst, a, b []byte, op int) int {
	total := 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		va := binary.LittleEndian.Uint64(a[i:])
		vb := binary.LittleEndian.Uint64(b[i:])
		var v uint64
		switch op {
		case rpScalarAnd:
			v = va & vb
		case rpScalarOr:
			v = va | vb
		default:
			v = va &^ vb
		}
		binary.LittleEndian.PutUint64(dst[i:], v)
		total += bits.OnesCount64(v)
	}
	return total
}

func rpBitmapAndIntoScalar(dst, a, b []byte) int { return rpBitmapBinScalar(dst, a, b, rpScalarAnd) }
func rpBitmapOrIntoScalar(dst, a, b []byte) int  { return rpBitmapBinScalar(dst, a, b, rpScalarOr) }
func rpBitmapAndNotIntoScalar(dst, a, b []byte) int {
	return rpBitmapBinScalar(dst, a, b, rpScalarAndNot)
}

func rpBitmapAndAndNotIntoScalar(dstAnd, dstAndNot, a, b []byte) (int, int) {
	totalAnd, totalNot := 0, 0
	for i := 0; i < vrpBmpBytes; i += 8 {
		va := binary.LittleEndian.Uint64(a[i:])
		vb := binary.LittleEndian.Uint64(b[i:])
		vAnd := va & vb
		vNot := va &^ vb
		binary.LittleEndian.PutUint64(dstAnd[i:], vAnd)
		binary.LittleEndian.PutUint64(dstAndNot[i:], vNot)
		totalAnd += bits.OnesCount64(vAnd)
		totalNot += bits.OnesCount64(vNot)
	}
	return totalAnd, totalNot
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

func rpArrayAndBytesCore(dst []uint16, a []byte, nA int, b []byte, nB int, collect bool) ([]uint16, int) {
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
				if collect {
					dst = append(dst, va)
				}
				cnt++
				pos++
			}
		}
		return dst, cnt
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
			if collect {
				dst = append(dst, va)
			}
			cnt++
			ia++
			ib++
		}
	}
	return dst, cnt
}

func rpArrayAndCountScalar(a []byte, nA int, b []byte, nB int) int {
	_, cnt := rpArrayAndBytesCore(nil, a, nA, b, nB, false)
	return cnt
}

func rpArrayAndU16IntoScalar(dst []uint16, a []byte, nA int, b []byte, nB int) []uint16 {
	out, _ := rpArrayAndBytesCore(dst, a, nA, b, nB, true)
	return out
}
