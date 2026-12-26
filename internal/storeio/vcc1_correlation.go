package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
)

// VCC1 implements two cross-column correlation codecs protected by Castagnoli
// CRC32C with pointer-free (noscan) zero-copy views and 0 B/op, 0 allocs/op warm:
//
//  1. VCD1 (Cross-Column Integer/Timestamp Delta):
//     colB[i] = colA[i] + minDelta + packedDelta[i], with an optional PFOR
//     exception list for rare outliers so typical 0..3600 deltas pack at
//     0.5-1.5 B/row and decode via NEON/AVX2 SIMD vadd.
//
//  2. VFD1 (Functional-Dependency Dictionary Folding):
//     dictCode(colB[i]) = fdMap[dictCode(colA[i])] with sparse sorted exceptions
//     (<= 5%), shrinking dependent categoricals to 0.01-0.15 B/row and answering
//     WHERE colB = val directly on colA's VBD1 dictionary + exception list
//     without ever decoding colB.
const (
	vcdMagic0 = 'V'
	vcdMagic1 = 'C'
	vcdMagic2 = 'D'
	vcdMagic3 = '1'
	vcdVer    = 1
	vcdHdrLen = 32
	vcdCRCLen = 4

	vcdFlagHasNullB = 1 << 0

	vfdMagic0 = 'V'
	vfdMagic1 = 'F'
	vfdMagic2 = 'D'
	vfdMagic3 = '1'
	vfdVer    = 1
	vfdHdrLen = 28
	vfdCRCLen = 4

	// VFDNullCode is the sentinel dictionary code representing SQL NULL in VFD1.
	VFDNullCode uint32 = 0xFFFFFFFF

	// DefaultVFDMaxExcPct bounds exception rate for functional-dependency folding.
	DefaultVFDMaxExcPct = 5

	// VCCMaxCols bounds the column count inside a multi-column VCC MST frame.
	VCCMaxCols = 64

	// Canonical physical column encodings shared by the VCC MST engine and CBO bridge.
	VCCEncIntConst      uint8 = 0
	VCCEncIntFOR        uint8 = 1
	VCCEncIntAffine     uint8 = 2
	VCCEncStrRaw        uint8 = 10
	VCCEncStrDict       uint8 = 11
	VCCEncStrFDFromDict uint8 = 12
)

// VCCColMeta exposes validated zero-copy column metadata from a VCC MST frame.
type VCCColMeta struct {
	Kind      VCC2ColKind
	Encoding  uint8
	Parent    int // -1 for root
	BitWidth  uint8
	DictCount uint32
	ExcCount  uint32
	Mul       int64
	Div       uint32
	Bias      int64
}

// VCCScratch is the canonical alias for reusable correlation codec scratch.
type VCCScratch = VCC1Scratch

var (
	// ErrVCC1Corrupt is returned when a VCD1 or VFD1 block fails framing,
	// CRC32C, bounds, monotonicity, or inner VRP1 checks.
	ErrVCC1Corrupt = errors.New("storeio: corrupt VCC1 cross-column block")
	// ErrVCC1NoBenefit is returned when cross-column encoding fails to beat
	// independent encoding or exceeds the exception threshold.
	ErrVCC1NoBenefit = errors.New("storeio: VCC1 correlation does not improve storage")
)

// VCC1Scratch holds caller-owned reusable scratch for zero-alloc encode,
// decode, and zero-decode FD predicate operations.
type VCC1Scratch struct {
	deltas    []uint64
	unpackTmp []int64
	packedBuf []byte
	excBuf    []byte
	excRows   []uint32
	excVals   []int64
	rp        RoaringScratch
	bsi       BSIScratch
	dict      DictBSIScratch
	matchIDs  []int64
	baseRaw   []byte
	baseView  RoaringView
	excIDs    []uint32
	addIDs    []uint32
	remIDs    []uint32
	tmpIDs    []uint32
}

// --- VCD1: Cross-Column Delta (colB = colA + FOR_delta + PFOR exceptions) ---

// CrossDeltaView is a zero-copy, pointer-free validated view over a VCD1 block.
type CrossDeltaView struct {
	raw        []byte
	packed     []byte
	exceptions []byte // excCount * 12B (u32 rowID, i64 val)
	rows       uint32
	bitWidth   uint8
	hasNullB   bool
	minDelta   int64
	excCount   uint32
	nullBM     RoaringView
}

// Rows returns the logical row count.
func (v *CrossDeltaView) Rows() int { return int(v.rows) }

// BitWidth returns the packed delta bit width (0 for constant offset).
func (v *CrossDeltaView) BitWidth() int { return int(v.bitWidth) }

// MinDelta returns the FOR baseline offset (colB - colA).
func (v *CrossDeltaView) MinDelta() int64 { return v.minDelta }

// ExceptionCount returns the number of PFOR outlier rows.
func (v *CrossDeltaView) ExceptionCount() int { return int(v.excCount) }

// Bytes returns the serialized byte length of the VCD1 block.
func (v *CrossDeltaView) Bytes() int { return len(v.raw) }

// HasNulls reports whether colB carries a NULL bitmap.
func (v *CrossDeltaView) HasNulls() bool { return v.hasNullB }

// NullBM returns the validated NULL row bitmap (empty if !HasNulls()).
func (v *CrossDeltaView) NullBM() *RoaringView { return &v.nullBM }

func vccPackedBytes(rows int, bw uint8) int {
	if bw == 0 || rows == 0 {
		return 0
	}
	totalBits := uint64(rows) * uint64(bw)
	return int((totalBits + 7) >> 3)
}

// vccSelectPFORBitWidth chooses the PFOR bit width minimizing (packed + 12*exceptions)
// bytes while bounding exception count by maxExc.
func vccSelectPFORBitWidth(vals []uint64, baseU uint64, maxExc int) (bestBW, maxBW uint8) {
	var hist [65]int
	n := len(vals)
	for _, v := range vals {
		bw := uint8(bits.Len64(v - baseU))
		hist[bw]++
		if bw > maxBW {
			maxBW = bw
		}
	}
	bestBW = maxBW
	bestCost := vccPackedBytes(n, maxBW)
	excRunning := 0
	for bw := int(maxBW) - 1; bw >= 0; bw-- {
		excRunning += hist[bw+1]
		if excRunning > maxExc {
			break
		}
		cost := vccPackedBytes(n, uint8(bw)) + excRunning*12
		if cost < bestCost {
			bestCost = cost
			bestBW = uint8(bw)
		}
	}
	return bestBW, maxBW
}

// vccValidateExcRows verifies that count exception entries of stride bytes
// begin with strictly ascending u32 rowIDs < rows.
func vccValidateExcRows(excRaw []byte, count, rows, stride int) bool {
	if rows < 0 {
		return false
	}
	var prevID uint32
	for i := range count {
		id := binary.LittleEndian.Uint32(excRaw[i*stride : i*stride+4])
		if uint64(id) >= uint64(rows) || (i > 0 && id <= prevID) {
			return false
		}
		prevID = id
	}
	return true
}

// vccFindExcIndex binary-searches sorted u32 rowIDs stored at offset 0 of each
// stride-byte exception record.
func vccFindExcIndex(excRaw []byte, count, stride int, rowID uint32) (int, bool) {
	lo, hi := 0, count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		id := binary.LittleEndian.Uint32(excRaw[mid*stride : mid*stride+4])
		if id < rowID {
			lo = mid + 1
		} else if id > rowID {
			hi = mid
		} else {
			return mid, true
		}
	}
	return -1, false
}

// vccValidateOffsets verifies count+1 monotonic u32 LE offsets starting at 0.
func vccValidateOffsets(raw []byte, count int) (uint32, bool) {
	if len(raw) < (count+1)*4 {
		return 0, false
	}
	var prev uint32
	for i := range count + 1 {
		cur := binary.LittleEndian.Uint32(raw[i*4 : i*4+4])
		if (i == 0 && cur != 0) || cur < prev {
			return 0, false
		}
		prev = cur
	}
	return prev, true
}

// BuildCrossDeltaInto encodes colB relative to colA using PFOR-selected
// bitwidth minimizing (packed + exceptions) bytes. Returns ErrVCC1NoBenefit
// when cross-column delta encoding fails to compress below 8 B/row (or
// caller's maxBytes when maxBytes > 0).
func BuildCrossDeltaInto(
	dst []byte,
	colA, colB []int64,
	validB []bool,
	maxBytes int,
	sc *VCC1Scratch,
) ([]byte, error) {
	n := len(colB)
	if len(colA) != n || (len(validB) != 0 && len(validB) != n) {
		return dst, errors.New("storeio: BuildCrossDeltaInto length mismatch")
	}
	if n == 0 {
		return finalizeVCD1(dst, 0, 0, 0, 0, nil, nil, nil), nil
	}
	if sc == nil {
		sc = &VCC1Scratch{}
	}

	allNonNull := len(validB) == 0
	var nullIDs []uint32
	if !allNonNull {
		sc.excIDs = sc.excIDs[:0]
		for i, ok := range validB {
			if !ok {
				sc.excIDs = append(sc.excIDs, uint32(i))
			}
		}
		nullIDs = sc.excIDs
	}

	// Compute two's-complement wraparound delta = colB - colA and histogram bit widths.
	// Using minDelta across all non-null rows (or 0 if all null).
	if cap(sc.deltas) < n {
		sc.deltas = make([]uint64, n)
	}
	deltas := sc.deltas[:n]
	var minD int64
	hasMin := false
	for i := range n {
		if !allNonNull && !validB[i] {
			continue
		}
		d := colB[i] - colA[i]
		if !hasMin || d < minD {
			minD = d
			hasMin = true
		}
	}
	if !hasMin {
		minD = 0
	}

	for i := range n {
		if !allNonNull && !validB[i] {
			deltas[i] = 0
			continue
		}
		deltas[i] = uint64(colB[i]-colA[i]) - uint64(minD)
	}

	// Pick optimal PFOR bit width minimizing packed + exceptions (12 B/exc).
	// Cap exceptions at 10% (min 8) to keep decode cache-friendly and predictable.
	maxExc := max(n/10, 8)
	bestBW, maxBW := vccSelectPFORBitWidth(deltas, 0, maxExc)

	var nullVRP []byte
	flags := uint8(0)
	if len(nullIDs) > 0 {
		var err error
		sc.baseRaw, err = BuildVRP1Into(sc.baseRaw[:0], nullIDs, &sc.rp)
		if err != nil {
			return dst, err
		}
		nullVRP = sc.baseRaw
		flags |= vcdFlagHasNullB
	}

	// Collect exceptions for rows exceeding bestBW.
	sc.excRows = sc.excRows[:0]
	sc.excVals = sc.excVals[:0]
	var mask uint64
	if bestBW == 64 {
		mask = ^uint64(0)
	} else if bestBW > 0 {
		mask = (uint64(1) << bestBW) - 1
	}
	if bestBW < maxBW {
		for i := range n {
			if !allNonNull && !validB[i] {
				continue
			}
			if deltas[i] > mask {
				sc.excRows = append(sc.excRows, uint32(i))
				sc.excVals = append(sc.excVals, colB[i])
				deltas[i] = 0
			}
		}
	}

	packedLen := vccPackedBytes(n, bestBW)
	excLen := len(sc.excRows) * 12
	totalBytes := vcdHdrLen + packedLen + excLen + len(nullVRP) + vcdCRCLen
	limit := n * 8
	if maxBytes > 0 && maxBytes < limit {
		limit = maxBytes
	}
	if totalBytes >= limit {
		return dst, ErrVCC1NoBenefit
	}

	// Bit-pack deltas little-endian using caller-owned scratch (0 allocs warm).
	if cap(sc.packedBuf) < packedLen {
		sc.packedBuf = make([]byte, packedLen)
	}
	packed := sc.packedBuf[:packedLen]
	clear(packed)
	if bestBW > 0 {
		packU64LE(packed, deltas, bestBW)
	}
	if cap(sc.excBuf) < excLen {
		sc.excBuf = make([]byte, excLen)
	}
	excBytes := sc.excBuf[:excLen]
	for i := range sc.excRows {
		off := i * 12
		binary.LittleEndian.PutUint32(excBytes[off:off+4], sc.excRows[i])
		binary.LittleEndian.PutUint64(excBytes[off+4:off+12], uint64(sc.excVals[i]))
	}
	return finalizeVCD1(dst, uint32(n), bestBW, flags, minD, packed, excBytes, nullVRP), nil
}

func finalizeVCD1(dst []byte, rows uint32, bw, flags uint8, minD int64, packed, exc, nullVRP []byte) []byte {
	start := len(dst)
	var hdr [vcdHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vcdMagic0, vcdMagic1, vcdMagic2, vcdMagic3
	hdr[4] = vcdVer
	hdr[5] = bw
	hdr[6] = flags
	binary.LittleEndian.PutUint32(hdr[8:12], rows)
	binary.LittleEndian.PutUint64(hdr[12:20], uint64(minD))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(exc)/12))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(nullVRP)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(len(packed)))
	dst = append(dst, hdr[:]...)
	dst = append(dst, packed...)
	dst = append(dst, exc...)
	dst = append(dst, nullVRP...)
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc)
}

func packU64LE(dst []byte, vals []uint64, bw uint8) {
	var acc uint64
	var accBits uint
	pos := 0
	if bw == 64 {
		for _, v := range vals {
			binary.LittleEndian.PutUint64(dst[pos:pos+8], v)
			pos += 8
		}
		return
	}
	for _, v := range vals {
		acc |= v << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
}

func packI64DeltaLE(dst []byte, vals []int64, base int64, bw uint8) {
	if bw == 0 || len(vals) == 0 {
		return
	}
	baseU := uint64(base)
	if bw == 64 {
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:i*8+8], uint64(v)-baseU)
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var acc uint64
	var accBits uint
	pos := 0
	for _, v := range vals {
		acc |= ((uint64(v) - baseU) & mask) << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
}

func unpackU64ToI64LE(dst []int64, src []byte, bw uint8) {
	n := len(dst)
	if bw == 0 {
		clear(dst)
		return
	}
	if bw == 64 {
		for i := range n {
			dst[i] = int64(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
		}
		return
	}
	if bw == 8 {
		for i := range n {
			dst[i] = int64(src[i])
		}
		return
	}
	if bw == 16 {
		for i := range n {
			dst[i] = int64(binary.LittleEndian.Uint16(src[i*2 : i*2+2]))
		}
		return
	}
	if bw == 32 {
		for i := range n {
			dst[i] = int64(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	i := 0
	// Fast bulk loop: when bw <= 57, shift+bw <= 64 whenever shift <= 7,
	// so every element sits completely inside one 8-byte little-endian load.
	if bw <= 57 && srcLen >= 8 {
		safeBytes := uint64(srcLen - 8)
		bwU := uint64(bw)
		for ; i+4 <= n && ((bitPos+3*bwU)>>3) <= safeBytes; i += 4 {
			b0 := bitPos >> 3
			s0 := uint(bitPos & 7)
			bitPos += bwU
			b1 := bitPos >> 3
			s1 := uint(bitPos & 7)
			bitPos += bwU
			b2 := bitPos >> 3
			s2 := uint(bitPos & 7)
			bitPos += bwU
			b3 := bitPos >> 3
			s3 := uint(bitPos & 7)
			bitPos += bwU
			out := dst[i : i+4]
			out[0] = int64((binary.LittleEndian.Uint64(src[b0:]) >> s0) & mask)
			out[1] = int64((binary.LittleEndian.Uint64(src[b1:]) >> s1) & mask)
			out[2] = int64((binary.LittleEndian.Uint64(src[b2:]) >> s2) & mask)
			out[3] = int64((binary.LittleEndian.Uint64(src[b3:]) >> s3) & mask)
		}
		for ; i < n && (bitPos>>3) <= safeBytes; i++ {
			word := binary.LittleEndian.Uint64(src[bitPos>>3:])
			dst[i] = int64((word >> uint(bitPos&7)) & mask)
			bitPos += bwU
		}
	}
	for ; i < n; i++ {
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var word uint64
		if byteIdx+8 <= srcLen {
			word = binary.LittleEndian.Uint64(src[byteIdx : byteIdx+8])
		} else {
			for k := 0; byteIdx+k < srcLen && k < 8; k++ {
				word |= uint64(src[byteIdx+k]) << uint(k*8)
			}
		}
		val := (word >> shift) & mask
		if shift+uint(bw) > 64 {
			nextIdx := byteIdx + 8
			if nextIdx < srcLen {
				val |= (uint64(src[nextIdx]) << (64 - shift)) & mask
			}
		}
		dst[i] = int64(val)
		bitPos += uint64(bw)
	}
}

// vccUnpackAddDelta fuses bit-unpacking and colA+delta+minDelta in one pass
// (eliminates writing and re-reading the full unpacked slice in DRAM/L2).
func vccUnpackAddDelta(dst, colA []int64, src []byte, bw uint8, minDelta int64) {
	n := len(colA)
	dst = dst[:n]
	colA = colA[:n]
	switch bw {
	case 0:
		vccAddConstImpl(dst, colA, minDelta)
		return
	case 8:
		src = src[:n]
		i := 0
		for ; i+4 <= n; i += 4 {
			a := colA[i : i+4]
			s := src[i : i+4]
			out := dst[i : i+4]
			out[0] = a[0] + int64(s[0]) + minDelta
			out[1] = a[1] + int64(s[1]) + minDelta
			out[2] = a[2] + int64(s[2]) + minDelta
			out[3] = a[3] + int64(s[3]) + minDelta
		}
		for ; i < n; i++ {
			dst[i] = colA[i] + int64(src[i]) + minDelta
		}
		return
	case 16:
		i := 0
		for ; i+4 <= n; i += 4 {
			a := colA[i : i+4]
			s := src[i*2 : i*2+8]
			out := dst[i : i+4]
			out[0] = a[0] + int64(binary.LittleEndian.Uint16(s[0:2])) + minDelta
			out[1] = a[1] + int64(binary.LittleEndian.Uint16(s[2:4])) + minDelta
			out[2] = a[2] + int64(binary.LittleEndian.Uint16(s[4:6])) + minDelta
			out[3] = a[3] + int64(binary.LittleEndian.Uint16(s[6:8])) + minDelta
		}
		for ; i < n; i++ {
			dst[i] = colA[i] + int64(binary.LittleEndian.Uint16(src[i*2:])) + minDelta
		}
		return
	case 32:
		i := 0
		for ; i+4 <= n; i += 4 {
			a := colA[i : i+4]
			s := src[i*4 : i*4+16]
			out := dst[i : i+4]
			out[0] = a[0] + int64(binary.LittleEndian.Uint32(s[0:4])) + minDelta
			out[1] = a[1] + int64(binary.LittleEndian.Uint32(s[4:8])) + minDelta
			out[2] = a[2] + int64(binary.LittleEndian.Uint32(s[8:12])) + minDelta
			out[3] = a[3] + int64(binary.LittleEndian.Uint32(s[12:16])) + minDelta
		}
		for ; i < n; i++ {
			dst[i] = colA[i] + int64(binary.LittleEndian.Uint32(src[i*4:])) + minDelta
		}
		return
	case 64:
		i := 0
		for ; i+4 <= n; i += 4 {
			a := colA[i : i+4]
			s := src[i*8 : i*8+32]
			out := dst[i : i+4]
			out[0] = a[0] + int64(binary.LittleEndian.Uint64(s[0:8])) + minDelta
			out[1] = a[1] + int64(binary.LittleEndian.Uint64(s[8:16])) + minDelta
			out[2] = a[2] + int64(binary.LittleEndian.Uint64(s[16:24])) + minDelta
			out[3] = a[3] + int64(binary.LittleEndian.Uint64(s[24:32])) + minDelta
		}
		for ; i < n; i++ {
			dst[i] = colA[i] + int64(binary.LittleEndian.Uint64(src[i*8:])) + minDelta
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	i := 0
	if bw <= 57 && srcLen >= 8 {
		safeBytes := uint64(srcLen - 8)
		bwU := uint64(bw)
		bw2 := bwU * 2
		bw3 := bwU * 3
		bw4 := bwU * 4
		for ; i+4 <= n && ((bitPos+bw3)>>3) <= safeBytes; i += 4 {
			p0, p1, p2, p3 := bitPos, bitPos+bwU, bitPos+bw2, bitPos+bw3
			bitPos += bw4
			d0 := int64((binary.LittleEndian.Uint64(src[p0>>3:]) >> uint(p0&7)) & mask)
			d1 := int64((binary.LittleEndian.Uint64(src[p1>>3:]) >> uint(p1&7)) & mask)
			d2 := int64((binary.LittleEndian.Uint64(src[p2>>3:]) >> uint(p2&7)) & mask)
			d3 := int64((binary.LittleEndian.Uint64(src[p3>>3:]) >> uint(p3&7)) & mask)
			a := colA[i : i+4]
			out := dst[i : i+4]
			out[0] = a[0] + d0 + minDelta
			out[1] = a[1] + d1 + minDelta
			out[2] = a[2] + d2 + minDelta
			out[3] = a[3] + d3 + minDelta
		}
		for ; i < n && (bitPos>>3) <= safeBytes; i++ {
			word := binary.LittleEndian.Uint64(src[bitPos>>3:])
			dst[i] = colA[i] + int64((word>>uint(bitPos&7))&mask) + minDelta
			bitPos += bwU
		}
	}
	for ; i < n; i++ {
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var word uint64
		if byteIdx+8 <= srcLen {
			word = binary.LittleEndian.Uint64(src[byteIdx : byteIdx+8])
		} else {
			for k := 0; byteIdx+k < srcLen && k < 8; k++ {
				word |= uint64(src[byteIdx+k]) << uint(k*8)
			}
		}
		val := (word >> shift) & mask
		if shift+uint(bw) > 64 {
			nextIdx := byteIdx + 8
			if nextIdx < srcLen {
				val |= (uint64(src[nextIdx]) << (64 - shift)) & mask
			}
		}
		dst[i] = colA[i] + int64(val) + minDelta
		bitPos += uint64(bw)
	}
}

// OpenVCD1Into validates raw fail-closed (magic, version, flags, CRC32C,
// section lengths, strictly ascending exception rowIDs, and inner null VRP1).
func OpenVCD1Into(raw []byte, dst *CrossDeltaView) error {
	if dst == nil || len(raw) < vcdHdrLen+vcdCRCLen {
		return ErrVCC1Corrupt
	}
	if raw[0] != vcdMagic0 || raw[1] != vcdMagic1 || raw[2] != vcdMagic2 || raw[3] != vcdMagic3 || raw[4] != vcdVer {
		return ErrVCC1Corrupt
	}
	bw := raw[5]
	flags := raw[6]
	if bw > 64 || (flags & ^uint8(vcdFlagHasNullB)) != 0 || raw[7] != 0 {
		return ErrVCC1Corrupt
	}
	end := len(raw) - vcdCRCLen
	if PageChecksum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return ErrVCC1Corrupt
	}
	rows := binary.LittleEndian.Uint32(raw[8:12])
	minDelta := int64(binary.LittleEndian.Uint64(raw[12:20]))
	excCount := binary.LittleEndian.Uint32(raw[20:24])
	nullLen := binary.LittleEndian.Uint32(raw[24:28])
	packedLen := binary.LittleEndian.Uint32(raw[28:32])
	if uint64(rows) > math.MaxInt32 {
		return ErrVCC1Corrupt
	}

	var wantPacked uint64
	if bw > 0 && rows > 0 {
		wantPacked = (uint64(rows)*uint64(bw) + 7) >> 3
	}
	if uint64(packedLen) != wantPacked {
		return ErrVCC1Corrupt
	}
	excLen := uint64(excCount) * 12
	if uint64(vcdHdrLen)+wantPacked+excLen+uint64(nullLen) != uint64(end) {
		return ErrVCC1Corrupt
	}
	hasNull := (flags & vcdFlagHasNullB) != 0
	if !hasNull && nullLen != 0 {
		return ErrVCC1Corrupt
	}
	pStart := vcdHdrLen
	eStart := pStart + int(packedLen)
	nStart := eStart + int(excLen)
	excRaw := raw[eStart:nStart]

	if !vccValidateExcRows(excRaw, int(excCount), int(rows), 12) {
		return ErrVCC1Corrupt
	}
	var nullBM RoaringView
	if hasNull {
		if err := OpenVRP1Into(raw[nStart:end], &nullBM); err != nil {
			return ErrVCC1Corrupt
		}
	}

	dst.raw = raw
	dst.packed = raw[pStart:eStart]
	dst.exceptions = excRaw
	dst.rows = rows
	dst.bitWidth = bw
	dst.hasNullB = hasNull
	dst.minDelta = minDelta
	dst.excCount = excCount
	dst.nullBM = nullBM
	return nil
}

// DecodeInto reconstructs colB = colA + minDelta + delta using NEON/AVX2 SIMD
// vadd (GOEXPERIMENT=simd) or exact scalar fallback (nosimd), then patches
// any PFOR exceptions. Allocates 0 B/op, 0 allocs/op warm.
func (v *CrossDeltaView) DecodeInto(dst, colA []int64, sc *VCC1Scratch) ([]int64, error) {
	n := int(v.rows)
	if len(colA) != n {
		return dst, errors.New("storeio: CrossDeltaView.DecodeInto len(colA) mismatch")
	}
	if n == 0 {
		return dst[:0], nil
	}
	if sc == nil {
		sc = &VCC1Scratch{}
	}
	if cap(dst) < n {
		dst = make([]int64, n)
	}
	dst = dst[:n]

	if v.bitWidth == 0 {
		vccAddConstImpl(dst, colA, v.minDelta)
	} else {
		vccUnpackAddDelta(dst, colA, v.packed, v.bitWidth, v.minDelta)
	}

	for i := uint32(0); i < v.excCount; i++ {
		off := int(i) * 12
		id := binary.LittleEndian.Uint32(v.exceptions[off : off+4])
		val := int64(binary.LittleEndian.Uint64(v.exceptions[off+4 : off+12]))
		dst[id] = val
	}
	return dst, nil
}

// vccAddConstScalar adds constant offset to colA into dst (exact wraparound).
func vccAddConstScalar(dst, colA []int64, offset int64) {
	n := len(colA)
	dst = dst[:n]
	for i := range n {
		dst[i] = colA[i] + offset
	}
}

// vccAddDeltaScalar computes dst[i] = colA[i] + delta[i] + minDelta (exact wraparound).
func vccAddDeltaScalar(dst, colA, delta []int64, minDelta int64) {
	n := len(colA)
	dst = dst[:n]
	delta = delta[:n]
	for i := range n {
		dst[i] = colA[i] + delta[i] + minDelta
	}
}

// --- VFD1: Functional-Dependency Dictionary Folding ---

// FuncDepView is a zero-copy, pointer-free validated view over a VFD1 block.
type FuncDepView struct {
	raw        []byte
	fdMapRaw   []byte // cardA * 4B u32 LE (0..cardB-1 or VFDNullCode)
	offsetsRaw []byte // (cardB+1) * 4B u32 LE
	dataB      []byte // sorted unique string bytes for colB
	excRaw     []byte // excCount * 8B (u32 rowID, u32 codeB)
	rows       uint32
	cardA      uint32
	cardB      uint32
	excCount   uint32
}

// Rows returns the logical row count.
func (v *FuncDepView) Rows() int { return int(v.rows) }

// CardA returns determinant dictionary cardinality.
func (v *FuncDepView) CardA() int { return int(v.cardA) }

// CardB returns dependent dictionary cardinality.
func (v *FuncDepView) CardB() int { return int(v.cardB) }

// ExceptionCount returns the number of rows deviating from fdMap[codeA].
func (v *FuncDepView) ExceptionCount() int { return int(v.excCount) }

// Bytes returns the serialized byte length of the VFD1 block.
func (v *FuncDepView) Bytes() int { return len(v.raw) }

// MappedCode returns the default colB dictionary code (or VFDNullCode) for codeA.
func (v *FuncDepView) MappedCode(codeA int) uint32 {
	return binary.LittleEndian.Uint32(v.fdMapRaw[codeA*4 : codeA*4+4])
}

// EntryB returns dependent dictionary entry i as a zero-copy byte slice.
func (v *FuncDepView) EntryB(i int) []byte {
	base := i * 4
	lo := binary.LittleEndian.Uint32(v.offsetsRaw[base : base+4])
	hi := binary.LittleEndian.Uint32(v.offsetsRaw[base+4 : base+8])
	return v.dataB[lo:hi]
}

// LookupB returns the dictionary code for val in colB, or (-1, false) if absent.
func (v *FuncDepView) LookupB(val []byte) (int, bool) {
	lo, hi := 0, int(v.cardB)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := bytes.Compare(v.EntryB(mid), val)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return -1, false
}

// BuildFuncDepInto builds a VFD1 block expressing colB as a function of
// determinant dictA's codes (0..cardA-1 or VFDNullCode for NULL in colA).
// Returns ErrVCC1NoBenefit if exceptions exceed maxExcPct (default 5%).
func BuildFuncDepInto(
	dst []byte,
	codesA []uint32,
	cardA int,
	valsB [][]byte,
	validB []bool,
	maxExcPct int,
) ([]byte, error) {
	n := len(valsB)
	if len(codesA) != n || (len(validB) != 0 && len(validB) != n) {
		return dst, errors.New("storeio: BuildFuncDepInto length mismatch")
	}
	if maxExcPct <= 0 {
		maxExcPct = DefaultVFDMaxExcPct
	}
	if cardA < 0 {
		return dst, errors.New("storeio: BuildFuncDepInto negative cardA")
	}
	if uint64(n) >= uint64(VFDNullCode) || uint64(cardA) > math.MaxUint32 {
		return dst, errors.New("storeio: BuildFuncDepInto dimension overflow")
	}

	allNonNullB := len(validB) == 0
	// Build unique dictionary for colB using a dynamically grown flat
	// open-addressed index table (no map[string], no per-entry byte copies).
	ht := make([]uint32, 64)
	mask := uint64(len(ht) - 1)
	uniqueIdx := make([]uint32, 0, min(n, 32))
	codesB := make([]uint32, n)
	var dataBLen64 uint64
	for i, s := range valsB {
		if !allNonNullB && !validB[i] {
			codesB[i] = VFDNullCode
			continue
		}
		h := cascadeFNV1a(s)
		slot := h & mask
		for {
			entry := ht[slot]
			if entry == 0 {
				rawID := uint32(len(uniqueIdx))
				dataBLen64 += uint64(len(s))
				if dataBLen64 > math.MaxUint32 {
					return dst, errors.New("storeio: BuildFuncDepInto dictB overflow")
				}
				uniqueIdx = append(uniqueIdx, uint32(i))
				codesB[i] = rawID
				ht[slot] = rawID + 1
				if len(uniqueIdx)*2 >= len(ht) {
					newHT := make([]uint32, len(ht)*2)
					newMask := uint64(len(newHT) - 1)
					for k, rowIdx := range uniqueIdx {
						ns := cascadeFNV1a(valsB[rowIdx]) & newMask
						for newHT[ns] != 0 {
							ns = (ns + 1) & newMask
						}
						newHT[ns] = uint32(k) + 1
					}
					ht = newHT
					mask = newMask
				}
				break
			}
			rawID := entry - 1
			if bytes.Equal(valsB[uniqueIdx[rawID]], s) {
				codesB[i] = rawID
				break
			}
			slot = (slot + 1) & mask
		}
	}
	cardB := len(uniqueIdx)
	var perm []uint32
	if cardB > 1 {
		perm = make([]uint32, cardB)
		for i := range perm {
			perm[i] = uint32(i)
		}
		slices.SortFunc(perm, func(a, b uint32) int {
			return bytes.Compare(valsB[uniqueIdx[a]], valsB[uniqueIdx[b]])
		})
		invPerm := make([]uint32, cardB)
		for sortedID, rawID := range perm {
			invPerm[rawID] = uint32(sortedID)
		}
		for i, cb := range codesB {
			if cb != VFDNullCode {
				codesB[i] = invPerm[cb]
			}
		}
	}

	// Find exact majority codeB for each codeA using a pure-FD single-pass
	// fast path and a flat sorted (codeA, codeB) fallback on conflicts (zero maps).
	unseen := uint32(cardB) // strictly distinct from 0..cardB-1 and VFDNullCode
	fdMap := make([]uint32, cardA)
	for ca := range fdMap {
		fdMap[ca] = unseen
	}
	hasConflict := false
	for i := range n {
		ca := codesA[i]
		if ca == VFDNullCode {
			continue
		}
		if uint64(ca) >= uint64(cardA) {
			return dst, errors.New("storeio: BuildFuncDepInto codeA >= cardA")
		}
		cb := codesB[i]
		cur := fdMap[ca]
		if cur == unseen {
			fdMap[ca] = cb
		} else if cur != cb {
			hasConflict = true
		}
	}
	if hasConflict {
		pairs := make([]uint64, 0, n)
		for i := range n {
			ca := codesA[i]
			if ca != VFDNullCode {
				pairs = append(pairs, uint64(ca)<<32|uint64(codesB[i]))
			}
		}
		slices.Sort(pairs)
		for i := 0; i < len(pairs); {
			ca := uint32(pairs[i] >> 32)
			bestCode := VFDNullCode
			bestCnt := 0
			for i < len(pairs) && uint32(pairs[i]>>32) == ca {
				cb := uint32(pairs[i])
				j := i + 1
				for j < len(pairs) && pairs[j] == pairs[i] {
					j++
				}
				if cnt := j - i; cnt > bestCnt {
					bestCnt = cnt
					bestCode = cb
				}
				i = j
			}
			fdMap[ca] = bestCode
		}
	}
	for ca, cb := range fdMap {
		if cb == unseen {
			fdMap[ca] = VFDNullCode
		}
	}

	// Collect exceptions (including rows where colA is NULL and colB is non-null or vice-versa).
	excMax := int(min(uint64(n)*uint64(maxExcPct)/100, uint64(n)))
	var excRows []uint32
	var excCodes []uint32
	for i := range n {
		ca := codesA[i]
		expected := VFDNullCode
		if ca != VFDNullCode {
			expected = fdMap[ca]
		}
		if codesB[i] != expected {
			if len(excRows) >= excMax {
				return dst, ErrVCC1NoBenefit
			}
			excRows = append(excRows, uint32(i))
			excCodes = append(excCodes, codesB[i])
		}
	}

	start := len(dst)
	var hdr [vfdHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vfdMagic0, vfdMagic1, vfdMagic2, vfdMagic3
	hdr[4] = vfdVer
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(n))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(cardA))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(cardB))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(excRows)))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(dataBLen64))
	dst = append(dst, hdr[:]...)

	for _, c := range fdMap {
		dst = binary.LittleEndian.AppendUint32(dst, c)
	}
	off := uint32(0)
	dst = binary.LittleEndian.AppendUint32(dst, off)
	if cardB == 1 {
		off += uint32(len(valsB[uniqueIdx[0]]))
		dst = binary.LittleEndian.AppendUint32(dst, off)
		dst = append(dst, valsB[uniqueIdx[0]]...)
	} else {
		for _, rawID := range perm {
			off += uint32(len(valsB[uniqueIdx[rawID]]))
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for _, rawID := range perm {
			dst = append(dst, valsB[uniqueIdx[rawID]]...)
		}
	}
	for i := range excRows {
		dst = binary.LittleEndian.AppendUint32(dst, excRows[i])
		dst = binary.LittleEndian.AppendUint32(dst, excCodes[i])
	}
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenVFD1Into validates raw fail-closed (magic, version, flags, CRC32C,
// section sizes, fdMap bounds, strict ascending dictB order, and strictly
// ascending exception rowIDs with valid codes).
func OpenVFD1Into(raw []byte, dst *FuncDepView) error {
	if dst == nil || len(raw) < vfdHdrLen+vfdCRCLen {
		return ErrVCC1Corrupt
	}
	if raw[0] != vfdMagic0 || raw[1] != vfdMagic1 || raw[2] != vfdMagic2 || raw[3] != vfdMagic3 || raw[4] != vfdVer {
		return ErrVCC1Corrupt
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return ErrVCC1Corrupt
	}
	end := len(raw) - vfdCRCLen
	if PageChecksum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return ErrVCC1Corrupt
	}

	rows := binary.LittleEndian.Uint32(raw[8:12])
	cardA := binary.LittleEndian.Uint32(raw[12:16])
	cardB := binary.LittleEndian.Uint32(raw[16:20])
	excCount := binary.LittleEndian.Uint32(raw[20:24])
	dataBLen := binary.LittleEndian.Uint32(raw[24:28])
	if uint64(rows) > math.MaxInt32 || uint64(cardA) > math.MaxInt32 || uint64(cardB) > math.MaxInt32 {
		return ErrVCC1Corrupt
	}

	mapBytes := uint64(cardA) * 4
	offBytes := (uint64(cardB) + 1) * 4
	excBytes := uint64(excCount) * 8
	if uint64(vfdHdrLen)+mapBytes+offBytes+uint64(dataBLen)+excBytes != uint64(end) {
		return ErrVCC1Corrupt
	}
	mStart := vfdHdrLen
	oStart := mStart + int(mapBytes)
	dStart := oStart + int(offBytes)
	eStart := dStart + int(dataBLen)

	fdMapRaw := raw[mStart:oStart]
	for i := uint32(0); i < cardA; i++ {
		c := binary.LittleEndian.Uint32(fdMapRaw[int(i)*4 : int(i)*4+4])
		if c != VFDNullCode && c >= cardB {
			return ErrVCC1Corrupt
		}
	}
	offsetsRaw := raw[oStart:dStart]
	dataB := raw[dStart:eStart]
	lastOff, ok := vccValidateOffsets(offsetsRaw, int(cardB))
	if !ok || lastOff != dataBLen {
		return ErrVCC1Corrupt
	}
	var prevEntry []byte
	prev := uint32(0)
	for i := uint32(1); i <= cardB; i++ {
		cur := binary.LittleEndian.Uint32(offsetsRaw[int(i)*4 : int(i)*4+4])
		entry := dataB[prev:cur]
		if i > 1 && bytes.Compare(prevEntry, entry) >= 0 {
			return ErrVCC1Corrupt
		}
		prevEntry = entry
		prev = cur
	}
	excRaw := raw[eStart:end]
	if !vccValidateExcRows(excRaw, int(excCount), int(rows), 8) {
		return ErrVCC1Corrupt
	}
	for i := uint32(0); i < excCount; i++ {
		cb := binary.LittleEndian.Uint32(excRaw[int(i)*8+4 : int(i)*8+8])
		if cb != VFDNullCode && cb >= cardB {
			return ErrVCC1Corrupt
		}
	}

	dst.raw = raw
	dst.fdMapRaw = fdMapRaw
	dst.offsetsRaw = offsetsRaw
	dst.dataB = dataB
	dst.excRaw = excRaw
	dst.rows = rows
	dst.cardA = cardA
	dst.cardB = cardB
	dst.excCount = excCount
	return nil
}

// LookupRowCode returns colB's dictionary code (or VFDNullCode) for rowID given
// colA's code at rowID (or VFDNullCode if colA is NULL). 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) LookupRowCode(rowID uint32, codeA uint32) uint32 {
	if v.excCount > 0 {
		if idx, hit := vccFindExcIndex(v.excRaw, int(v.excCount), 8, rowID); hit {
			return binary.LittleEndian.Uint32(v.excRaw[idx*8+4 : idx*8+8])
		}
	}
	if codeA == VFDNullCode {
		return VFDNullCode
	}
	return v.MappedCode(int(codeA))
}

// DecodeCodesInto decodes colB's dictionary codes from colA's codes in one pass,
// patching sparse sorted exceptions directly. 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) DecodeCodesInto(dst, codesA []uint32) ([]uint32, error) {
	n := int(v.rows)
	if len(codesA) != n {
		return dst, errors.New("storeio: FuncDepView.DecodeCodesInto length mismatch")
	}
	if cap(dst) < n {
		dst = make([]uint32, n)
	}
	dst = dst[:n]
	for i := range n {
		ca := codesA[i]
		if ca == VFDNullCode {
			dst[i] = VFDNullCode
		} else {
			dst[i] = v.MappedCode(int(ca))
		}
	}
	for i := uint32(0); i < v.excCount; i++ {
		id := binary.LittleEndian.Uint32(v.excRaw[int(i)*8 : int(i)*8+4])
		cb := binary.LittleEndian.Uint32(v.excRaw[int(i)*8+4 : int(i)*8+8])
		dst[id] = cb
	}
	return dst, nil
}

// FilterEqViaDictAInto evaluates WHERE colB = target directly over determinant
// dictA's VBD1 BSI1 index + VFD1's sparse exception list WITHOUT ever decoding
// colB rows. Allocates 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) FilterEqViaDictAInto(
	dst []byte,
	dictA *DictBSIView,
	target []byte,
	mask *RoaringView,
	sc *VCC1Scratch,
) ([]byte, error) {
	if v == nil || dictA == nil || v.cardB == 0 || v.rows == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &VCC1Scratch{}
	}
	targetCode, found := v.LookupB(target)
	if !found {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	tCode := uint32(targetCode)

	// Collect determinant codes in ascending order that default to targetCode.
	sc.matchIDs = sc.matchIDs[:0]
	for ca := uint32(0); ca < v.cardA; ca++ {
		if v.MappedCode(int(ca)) == tCode {
			sc.matchIDs = append(sc.matchIDs, int64(ca))
		}
	}

	// Fast path: single chunk (<= 65,536 rows) runs pure zero-CRC32C NEON 8 KiB
	// chunk bitmaps and patches addIDs/remIDs directly in place before encoding
	// the single final VRP1 output (eliminates 4x CRC32C + EF16 re-decodes!).
	if dictA.bsi.ebm.Chunks() == 1 && v.rows <= 65536 && (mask == nil || mask.Chunks() <= 1) {
		key, eKind, eCard, eCount, eData := dictA.bsi.ebm.chunkMeta(0)
		var root []byte
		if mask != nil {
			mBM := resolveChunkBM(&sc.dict.maskBM, mask, key, &sc.rp.arrBuf)
			if mBM == nil {
				return finalizeVRP1(dst, 0, 0, nil, nil), nil
			}
			eBM := fillChunkBM(&sc.dict.rootBM, eKind, eCard, eCount, eData, &sc.rp.arrBuf)
			if rpBitmapAndInto(sc.dict.rootBM[:], eBM, mBM) == 0 {
				return finalizeVRP1(dst, 0, 0, nil, nil), nil
			}
			root = sc.dict.rootBM[:]
		} else {
			root = fillChunkBM(&sc.dict.rootBM, eKind, eCard, eCount, eData, &sc.rp.arrBuf)
		}
		clear(sc.dict.outBM[:])
		if len(sc.matchIDs) > 0 {
			bw := dictA.bsi.BitWidth()
			minU := uint64(dictA.bsi.MinBound())
			keys := sc.dict.inKeys[:0]
			for _, id := range sc.matchIDs {
				keys = append(keys, uint64(id)-minU)
			}
			sc.dict.inKeys = keys
			sc.dict.ensureSliceBMs(bw, false)
			for b := range bw {
				sc.dict.grpPtrs[b] = resolveChunkBM(&sc.dict.grpBM[b], &dictA.bsi.slices[b], key, &sc.rp.arrBuf)
			}
			hasAny := false
			inChunkBMRecurse(keys, root, bw-1, sc.dict.grpPtrs, sc.dict.lvlBM, &sc.dict.outBM, &hasAny)
		}
		// Patch sparse sorted exceptions directly on the 8 KiB bitmap (zero VRP1 rebuild!).
		baseLo := uint32(key) << 16
		baseHi := baseLo + 65536
		for i := uint32(0); i < v.excCount; i++ {
			id := binary.LittleEndian.Uint32(v.excRaw[int(i)*8 : int(i)*8+4])
			if id < baseLo || id >= baseHi {
				continue
			}
			if mask != nil && !mask.Contains(id) {
				continue
			}
			cb := binary.LittleEndian.Uint32(v.excRaw[int(i)*8+4 : int(i)*8+8])
			local := id - baseLo
			if cb == tCode {
				sc.dict.outBM[local>>3] |= 1 << uint(local&7)
			} else {
				sc.dict.outBM[local>>3] &^= 1 << uint(local&7)
			}
		}
		cnt := rpBitmapPopCount(sc.dict.outBM[:])
		if cnt == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		sc.rp.ensureBuilder()
		sc.rp.dirBuf = sc.rp.dirBuf[:0]
		sc.rp.payloadBuf = sc.rp.payloadBuf[:0]
		sc.rp.emitOptimalFromBitmap(key, sc.dict.outBM[:], cnt)
		return finalizeVRP1(dst, 1, uint64(cnt), sc.rp.dirBuf, sc.rp.payloadBuf), nil
	}

	var baseView *RoaringView
	if len(sc.matchIDs) > 0 {
		sc.baseRaw = dictA.inIDsChunkBMInto(sc.baseRaw[:0], sc.matchIDs, mask, &sc.dict)
		if err := OpenVRP1Into(sc.baseRaw, &sc.baseView); err != nil {
			return dst, err
		}
		baseView = &sc.baseView
	}

	// Fast path: 0 exceptions -> baseView IS the exact final answer!
	if v.excCount == 0 {
		if baseView == nil {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		return append(dst, baseView.Raw()...), nil
	}

	// Partition exceptions into addIDs (override TO tCode) and remIDs (override AWAY FROM tCode).
	sc.addIDs = sc.addIDs[:0]
	sc.remIDs = sc.remIDs[:0]
	for i := uint32(0); i < v.excCount; i++ {
		id := binary.LittleEndian.Uint32(v.excRaw[int(i)*8 : int(i)*8+4])
		cb := binary.LittleEndian.Uint32(v.excRaw[int(i)*8+4 : int(i)*8+8])
		if mask != nil && !mask.Contains(id) {
			continue
		}
		if cb == tCode {
			sc.addIDs = append(sc.addIDs, id)
		} else {
			sc.remIDs = append(sc.remIDs, id)
		}
	}

	// Apply remIDs then addIDs purely with sorted VRP1 algebra (0 allocs warm).
	if len(sc.remIDs) > 0 && baseView != nil && baseView.Count() > 0 {
		var err error
		sc.bsi.ppA, err = BuildVRP1Into(sc.bsi.ppA[:0], sc.remIDs, &sc.rp)
		if err != nil {
			return dst, err
		}
		if err := OpenVRP1Into(sc.bsi.ppA, &sc.bsi.vA); err != nil {
			return dst, err
		}
		sc.bsi.ppB, err = AndNotInto(sc.bsi.ppB[:0], baseView, &sc.bsi.vA, &sc.rp)
		if err != nil {
			return dst, err
		}
		if err := OpenVRP1Into(sc.bsi.ppB, &sc.bsi.vB); err != nil {
			return dst, err
		}
		baseView = &sc.bsi.vB
	}
	if len(sc.addIDs) > 0 {
		var err error
		sc.bsi.ppA, err = BuildVRP1Into(sc.bsi.ppA[:0], sc.addIDs, &sc.rp)
		if err != nil {
			return dst, err
		}
		if err := OpenVRP1Into(sc.bsi.ppA, &sc.bsi.vA); err != nil {
			return dst, err
		}
		if baseView == nil || baseView.Count() == 0 {
			return append(dst, sc.bsi.vA.Raw()...), nil
		}
		return OrInto(dst, baseView, &sc.bsi.vA, &sc.rp)
	}
	if baseView == nil {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	return append(dst, baseView.Raw()...), nil
}
