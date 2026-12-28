package storeio

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// VCC1 implements two cross-column correlation codecs protected by Castagnoli
// CRC32C with pointer-free (noscan) zero-copy views and 0 B/op, 0 allocs/op warm:
//
//  1. VCD1 (Cross-Column Integer/Timestamp Delta):
//     colB[i] = colA[i] + minDelta + packedDelta[i], with an optional PFOR
//     exception list for rare outliers so typical 0..3600 deltas pack at
//     0.5-1.5 B/row and decode via NEON/AVX2 SIMD vadd.
//
//  2. VDF1 (Functional-Dependency Dictionary Folding):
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
	vfdMagic1 = 'D'
	vfdMagic2 = 'F'
	vfdMagic3 = '1'
	vfdVer    = 1
	vfdHdrLen = 28
	vfdCRCLen = 4

	// VFDNullCode is the sentinel dictionary code representing SQL NULL in VDF1.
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

// VCCScratch is the canonical alias for reusable correlation codec scratch.
type VCCScratch = VCC1Scratch

var (
	// ErrVCC1Corrupt is returned when a VCD1 or VDF1 block fails framing,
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

func vccReadTailBits(src []byte, bitPos uint64, bw uint8, mask uint64) uint64 {
	srcLen := len(src)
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
	return val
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
		dst[i] = int64(vccReadTailBits(src, bitPos, bw, mask))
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
		dst[i] = colA[i] + int64(vccReadTailBits(src, bitPos, bw, mask)) + minDelta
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
