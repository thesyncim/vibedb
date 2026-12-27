package storeio

import (
	"encoding/binary"
	"strconv"
)

// Inline cross-column stream kinds for VCS1 compact primary leaves.
// Guarded by compactPrimaryHasVCC1 in the stripe header so older decoders fail
// closed. Every cross-column stream references an earlier hole (refHole < hole)
// in the same shape, guaranteeing an acyclic DAG and O(1) stack-cached decode.
//
// Wire format for compactStreamCrossDelta (v.data):
//
//	[0..1]   refHole  (uint16 LE, strictly < hole)
//	[2]      bitWidth (0..64 for int, 0..32 for date)
//	[3]      flags    (0 = bare int64, vccStreamFlagDate = quoted YYYY-MM-DD)
//	[4..11]  minDelta (int64 LE; two's-complement wraparound for int)
//	[12..15] excCount (uint32 LE; <= rows/4, strictly < rows)
//	[...]    packed   (((rows * bitWidth) + 7) >> 3 bytes, trailing bits zero)
//	[...]    exc      (excCount * 10 bytes: u16 rowID strictly ascending, i64 val)
//
// Wire format for compactStreamCrossFD (v.data; colB dict lives in v.dictDir/v.dictData):
//
//	[0..1]   refHole      (uint16 LE, strictly < hole)
//	[2..3]   refDictCount (uint16 LE, must equal ref.dictCount)
//	[4..5]   excCount     (uint16 LE, <= 5% of rows and < rows)
//	[6]      mapWidth     (1 if colB dictCount <= 256 else 2)
//	[7]      flags        (0; reserved)
//	[...]    fdMap        (refDictCount * mapWidth bytes, each < colB dictCount)
//	[...]    exc          (excCount * (2 + mapWidth) bytes: u16 rowID strictly ascending, colB dictID)
const (
	vccCrossDeltaHdrBytes = 16
	vccCrossDeltaExcBytes = 10
	vccStreamFlagDate     = 1 << 0
	vccCrossFDHdrBytes    = 8
	vccMaxRefHoles        = 16
	vccMinShapeRows       = 16
)

// --- Validation (fail-closed) ---

func (v compactStreamView) validateCrossDeltaSyntax() bool {
	if v.kind != compactStreamCrossDelta || v.width != 0 || v.dictCount != 0 ||
		len(v.data) < vccCrossDeltaHdrBytes || v.count < vccMinShapeRows ||
		v.count > CompactPrimaryStripeMaxRows {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	bw := v.data[2]
	flags := v.data[3]
	excCount := int(binary.LittleEndian.Uint32(v.data[12:]))
	if refHole >= vccMaxRefHoles || flags&^vccStreamFlagDate != 0 {
		return false
	}
	isDate := flags&vccStreamFlagDate != 0
	if (!isDate && bw > 64) || (isDate && bw > 32) {
		return false
	}
	if excCount > v.count/4 || excCount >= v.count {
		return false
	}
	packedLen := vccCrossDeltaPackedBytes(v.count, bw)
	wantLen := uint64(vccCrossDeltaHdrBytes) + uint64(packedLen) + uint64(excCount)*vccCrossDeltaExcBytes
	if wantLen != uint64(len(v.data)) {
		return false
	}
	// Trailing unused bits in the final packed byte must be zero.
	if bw != 0 && packedLen != 0 {
		if rem := (v.count * int(bw)) & 7; rem != 0 {
			if v.data[vccCrossDeltaHdrBytes+packedLen-1]>>uint(rem) != 0 {
				return false
			}
		}
	}
	exc := v.data[vccCrossDeltaHdrBytes+packedLen:]
	dateLimit := int64(compactDaysBeforeYear(10_000))
	prev := -1
	for i := range excCount {
		rowID := int(binary.LittleEndian.Uint16(exc[i*vccCrossDeltaExcBytes:]))
		if rowID <= prev || rowID >= v.count {
			return false
		}
		if isDate {
			val := int64(binary.LittleEndian.Uint64(exc[i*vccCrossDeltaExcBytes+2:]))
			if val < 0 || val >= dateLimit {
				return false
			}
		}
		prev = rowID
	}
	return true
}

func (v compactStreamView) validateCrossDeltaRef(hole int, ref *compactStreamView) bool {
	if !v.validateCrossDeltaSyntax() || ref == nil || ref.count != v.count {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	if refHole >= hole {
		return false
	}
	isDate := v.data[3]&vccStreamFlagDate != 0
	if isDate {
		return ref.kind == compactStreamDate
	}
	return isVCCIntBaseKind(ref.kind)
}

func (v compactStreamView) validateCrossFDSyntax() bool {
	if v.kind != compactStreamCrossFD || v.width != 0 || v.dictCount == 0 ||
		len(v.data) < vccCrossFDHdrBytes || v.count < vccMinShapeRows ||
		v.count > CompactPrimaryStripeMaxRows {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	refDictCount := int(binary.LittleEndian.Uint16(v.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(v.data[4:]))
	mapWidth := int(v.data[6])
	flags := v.data[7]
	if refHole >= vccMaxRefHoles || refDictCount == 0 || flags != 0 {
		return false
	}
	wantMapWidth := 1
	if v.dictCount > 256 {
		wantMapWidth = 2
	}
	if mapWidth != wantMapWidth {
		return false
	}
	maxExc := (v.count * DefaultVFDMaxExcPct) / 100
	if excCount > maxExc || excCount >= v.count {
		return false
	}
	mapLen := refDictCount * mapWidth
	stride := 2 + mapWidth
	wantLen := uint64(vccCrossFDHdrBytes) + uint64(mapLen) + uint64(excCount)*uint64(stride)
	if wantLen != uint64(len(v.data)) {
		return false
	}
	mapData := v.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
	for a := range refDictCount {
		var bID int
		if mapWidth == 1 {
			bID = int(mapData[a])
		} else {
			bID = int(binary.LittleEndian.Uint16(mapData[a*2:]))
		}
		if bID >= v.dictCount {
			return false
		}
	}
	excData := v.data[vccCrossFDHdrBytes+mapLen:]
	prev := -1
	for i := range excCount {
		off := i * stride
		rowID := int(binary.LittleEndian.Uint16(excData[off:]))
		if rowID <= prev || rowID >= v.count {
			return false
		}
		var bID int
		if mapWidth == 1 {
			bID = int(excData[off+2])
		} else {
			bID = int(binary.LittleEndian.Uint16(excData[off+2:]))
		}
		if bID >= v.dictCount {
			return false
		}
		prev = rowID
	}
	return true
}

func (v compactStreamView) validateCrossFDRef(hole int, ref *compactStreamView) bool {
	if !v.validateCrossFDSyntax() || ref == nil || ref.count != v.count ||
		ref.kind != compactStreamDictionary || ref.dictCount == 0 {
		return false
	}
	refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
	refDictCount := int(binary.LittleEndian.Uint16(v.data[2:]))
	return refHole < hole && refDictCount == ref.dictCount
}

// --- Zero-alloc single-row & SIMD batch decode ---

func (v compactStreamView) vccIntAt(ordinal int) (int64, bool) {
	switch v.kind {
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		return base + int64(compactReadBits(v.data[8:], ordinal*int(v.width), int(v.width))), true
	case compactStreamDelta:
		return v.restartInteger(ordinal, 0)
	case compactStreamDeltaPack:
		return v.vccPackedDeltaIntAt(ordinal)
	case compactStreamDate:
		base := int32(binary.LittleEndian.Uint32(v.data))
		return int64(base + int32(compactReadBits(v.data[4:], ordinal*int(v.width), int(v.width)))), true
	default:
		return 0, false
	}
}

// vccPackedDeltaIntAt decodes one row from a compactStreamDeltaPack stream
// using the shared 4x-unrolled 64-bit bit-buffer refill decoder.
func (v compactStreamView) vccPackedDeltaIntAt(row int) (int64, bool) {
	if row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	if block*4+4 > len(v.data) {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	if len(v.data)-cursor < 9 {
		return 0, false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	width := int(v.data[cursor+8])
	steps := row - block*compactStreamRestart
	if steps == 0 || width == 0 {
		return value, true
	}
	return decodePackedDeltaSteps(value, v.data[cursor+9:], width, steps), true
}

func (v compactStreamView) vccDictIDAt(ordinal int) (uint32, bool) {
	if v.kind != compactStreamDictionary || ordinal < 0 || ordinal >= v.count {
		return 0, false
	}
	w := int(v.width)
	if w == 0 {
		return 0, true
	}
	bit := ordinal * w
	byteIdx := bit >> 3
	shift := bit & 7
	if w <= 8 && byteIdx < len(v.data) && shift+w <= 8 {
		return uint32((v.data[byteIdx] >> shift) & ((1 << w) - 1)), true
	}
	return uint32(compactReadBits(v.data, bit, w)), true
}

func (v compactStreamView) decodeCrossDeltaAt(ordinal int, refVal int64) (val int64, isDate, ok bool) {
	if ordinal < 0 || ordinal >= v.count || len(v.data) < vccCrossDeltaHdrBytes {
		return 0, false, false
	}
	bw := v.data[2]
	isDate = v.data[3]&vccStreamFlagDate != 0
	minDelta := int64(binary.LittleEndian.Uint64(v.data[4:]))
	excCount := int(binary.LittleEndian.Uint32(v.data[12:]))
	packedLen := vccCrossDeltaPackedBytes(v.count, bw)
	if excCount != 0 {
		exc := v.data[vccCrossDeltaHdrBytes+packedLen:]
		lo, hi := 0, excCount
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			r := int(binary.LittleEndian.Uint16(exc[mid*vccCrossDeltaExcBytes:]))
			if r < ordinal {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < excCount && int(binary.LittleEndian.Uint16(exc[lo*vccCrossDeltaExcBytes:])) == ordinal {
			ev := int64(binary.LittleEndian.Uint64(exc[lo*vccCrossDeltaExcBytes+2:]))
			if isDate && (ev < 0 || ev >= int64(compactDaysBeforeYear(10_000))) {
				return 0, isDate, false
			}
			return ev, isDate, true
		}
	}
	var u uint64
	if bw != 0 {
		u = compactReadBits(v.data[vccCrossDeltaHdrBytes:vccCrossDeltaHdrBytes+packedLen], ordinal*int(bw), int(bw))
	}
	val = refVal + minDelta + int64(u)
	if isDate && (val < 0 || val >= int64(compactDaysBeforeYear(10_000))) {
		return 0, isDate, false
	}
	return val, isDate, true
}

func (v compactStreamView) appendCrossDeltaAt(dst []byte, ordinal int, refVal int64) ([]byte, bool) {
	val, isDate, ok := v.decodeCrossDeltaAt(ordinal, refVal)
	if !ok {
		return dst, false
	}
	if isDate {
		return appendCompactDate(dst, int32(val)), true
	}
	return vccAppendCanonicalInt(dst, val), true
}

// vccAppendCanonicalInt extends AppendCanonicalInt's decimal-pair fast path to
// 7..10 digit values (covering Unix epoch timestamps and medium counters) so
// VCC1 leaf decoding avoids strconv.AppendInt/formatBase10 on the hot path.
func vccAppendCanonicalInt(dst []byte, v int64) []byte {
	if v >= 0 {
		if v < 1_000_000 {
			return AppendCanonicalInt(dst, v)
		}
		if v >= 100_000_000 && v < 10_000_000_000 {
			return vccAppendUint9to10(dst, uint64(v))
		}
		return strconv.AppendInt(dst, v, 10)
	}
	if v > -1_000_000 {
		return AppendCanonicalInt(dst, v)
	}
	if v <= -100_000_000 && v > -10_000_000_000 {
		dst = append(dst, '-')
		return vccAppendUint9to10(dst, uint64(-v))
	}
	return strconv.AppendInt(dst, v, 10)
}

func vccAppendUint9to10(dst []byte, v uint64) []byte {
	hi := v / 100_000_000
	lo := v - hi*100_000_000
	if hi >= 10 {
		at := hi * 2
		dst = append(dst, canonicalDecimalPairs[at], canonicalDecimalPairs[at+1])
	} else {
		dst = append(dst, byte(hi)+'0')
	}
	return appendFixedUint8(dst, uint32(lo))
}

func vccCanonicalIntLen(v int64) int {
	neg := 0
	var u uint64
	if v < 0 {
		neg = 1
		u = uint64(-v)
	} else {
		u = uint64(v)
	}
	switch {
	case u < 10:
		return neg + 1
	case u < 100:
		return neg + 2
	case u < 1_000:
		return neg + 3
	case u < 10_000:
		return neg + 4
	case u < 100_000:
		return neg + 5
	case u < 1_000_000:
		return neg + 6
	case u < 10_000_000:
		return neg + 7
	case u < 100_000_000:
		return neg + 8
	case u < 1_000_000_000:
		return neg + 9
	case u < 10_000_000_000:
		return neg + 10
	case u < 100_000_000_000:
		return neg + 11
	case u < 1_000_000_000_000:
		return neg + 12
	case u < 10_000_000_000_000:
		return neg + 13
	case u < 100_000_000_000_000:
		return neg + 14
	case u < 1_000_000_000_000_000:
		return neg + 15
	case u < 10_000_000_000_000_000:
		return neg + 16
	case u < 100_000_000_000_000_000:
		return neg + 17
	case u < 1_000_000_000_000_000_000:
		return neg + 18
	case u < 10_000_000_000_000_000_000:
		return neg + 19
	default:
		return neg + 20
	}
}

// decodeCrossDeltaBatchInto reconstructs all v.count values using NEON/AVX2
// SIMD vadd (reusing vccAddConstImpl / vccAddDeltaImpl from vcc1_correlation.go)
// at 0 B/op, 0 allocs/op warm.
func (v compactStreamView) decodeCrossDeltaBatchInto(dst, colA, unpackTmp []int64) bool {
	n := v.count
	if len(dst) < n || len(colA) < n || len(v.data) < vccCrossDeltaHdrBytes {
		return false
	}
	bw := v.data[2]
	minDelta := int64(binary.LittleEndian.Uint64(v.data[4:]))
	excCount := int(binary.LittleEndian.Uint32(v.data[12:]))
	packedLen := vccCrossDeltaPackedBytes(n, bw)
	dst = dst[:n]
	colA = colA[:n]
	if bw == 0 {
		vccAddConstImpl(dst, colA, minDelta)
	} else {
		if len(unpackTmp) < n {
			return false
		}
		packed := v.data[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen]
		tmp := unpackTmp[:n]
		w := int(bw)
		for i := range n {
			tmp[i] = int64(compactReadBits(packed, i*w, w))
		}
		vccAddDeltaImpl(dst, colA, tmp, minDelta)
	}
	if excCount != 0 {
		exc := v.data[vccCrossDeltaHdrBytes+packedLen:]
		for i := range excCount {
			rowID := int(binary.LittleEndian.Uint16(exc[i*vccCrossDeltaExcBytes:]))
			if rowID >= n {
				return false
			}
			dst[rowID] = int64(binary.LittleEndian.Uint64(exc[i*vccCrossDeltaExcBytes+2:]))
		}
	}
	return true
}

func (v compactStreamView) crossFDIDAt(ordinal int, refID uint32) (int, bool) {
	if ordinal < 0 || ordinal >= v.count || len(v.data) < vccCrossFDHdrBytes {
		return 0, false
	}
	refDictCount := int(binary.LittleEndian.Uint16(v.data[2:]))
	excCount := int(binary.LittleEndian.Uint16(v.data[4:]))
	mapWidth := int(v.data[6])
	if excCount == 0 && mapWidth == 1 {
		if int(refID) >= refDictCount || vccCrossFDHdrBytes+int(refID) >= len(v.data) {
			return 0, false
		}
		bID := int(v.data[vccCrossFDHdrBytes+int(refID)])
		if bID >= v.dictCount {
			return 0, false
		}
		return bID, true
	}
	mapLen := refDictCount * mapWidth
	stride := 2 + mapWidth
	if excCount != 0 {
		excData := v.data[vccCrossFDHdrBytes+mapLen:]
		lo, hi := 0, excCount
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			r := int(binary.LittleEndian.Uint16(excData[mid*stride:]))
			if r < ordinal {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < excCount && int(binary.LittleEndian.Uint16(excData[lo*stride:])) == ordinal {
			var bID int
			if mapWidth == 1 {
				bID = int(excData[lo*stride+2])
			} else {
				bID = int(binary.LittleEndian.Uint16(excData[lo*stride+2:]))
			}
			if bID >= v.dictCount {
				return 0, false
			}
			return bID, true
		}
	}
	if int(refID) >= refDictCount {
		return 0, false
	}
	mapData := v.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
	var bID int
	if mapWidth == 1 {
		bID = int(mapData[refID])
	} else {
		bID = int(binary.LittleEndian.Uint16(mapData[int(refID)*2:]))
	}
	if bID >= v.dictCount {
		return 0, false
	}
	return bID, true
}

func (v compactStreamView) appendCrossFDAt(dst []byte, ordinal int, refID uint32) ([]byte, bool) {
	bID, ok := v.crossFDIDAt(ordinal, refID)
	if !ok {
		return dst, false
	}
	entry, ok := v.dictionaryEntry(bID)
	if !ok {
		return dst, false
	}
	return append(dst, entry...), true
}
