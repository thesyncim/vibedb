package trgm

import (
	"encoding/binary"
	"math/bits"
)

// Dispatch hooks overridden in simd_arm64.go (NEON) and simd_amd64.go (AVX2)
// when GOEXPERIMENT=simd is enabled.
var (
	intersectCountImpl = intersectSortedUint32CountScalar
	intersectIntoImpl  = intersectSortedUint32IntoScalar
	encodeBP128Impl    = encodeBP128BlockScalar
	decodeBP128Impl    = decodeBP128BlockScalar
)

// BP128BlockSize is the fixed number of sorted uint32 postings per SIMD-BP128 block.
const BP128BlockSize = 128

// IntersectSortedUint32Count returns |a ∩ b| for two strictly ascending uint32 slices.
// Uses NEON (arm64) or AVX2 (amd64) vectorized comparison + galloping when GOEXPERIMENT=simd
// is enabled, and runs with 0 B/op, 0 allocs/op.
func IntersectSortedUint32Count(a, b []uint32) int {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return intersectCountImpl(a, b)
}

// IntersectSortedUint32Into appends the sorted intersection (a ∩ b) into dst[:0]
// for two strictly ascending uint32 slices. Runs with 0 allocs/op when cap(dst)
// is sufficient.
func IntersectSortedUint32Into(dst, a, b []uint32) []uint32 {
	dst = dst[:0]
	if len(a) == 0 || len(b) == 0 {
		return dst
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return intersectIntoImpl(dst, a, b)
}

// intersectAppendSortedUint32 appends (a ∩ b) to dst WITHOUT resetting dst[:0].
// Used by block-by-block posting list intersection.
func intersectAppendSortedUint32(dst, a, b []uint32) []uint32 {
	if len(a) == 0 || len(b) == 0 {
		return dst
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return intersectIntoAppendImpl(dst, a, b)
}

var intersectIntoAppendImpl = intersectSortedUint32AppendScalar

// EncodeBP128Block compresses 128 strictly ascending uint32 slots using 4-lane
// vertical SIMD-BP128 delta-minus-1 bitpacking into dst[:0], returning the chosen
// bit width (0..32) and the resulting slice (length 16*bitWidth bytes).
// Runs with 0 allocs/op when cap(dst) >= 512.
func EncodeBP128Block(dst []byte, slots *[BP128BlockSize]uint32) (uint8, []byte) {
	return encodeBP128Impl(dst, slots)
}

// DecodeBP128Block decompresses a 128-element BP128 block of bitWidth (0..32)
// starting at firstSlot into dst. src must have length >= 16*int(bitWidth).
// Uses SIMD unpacking + prefix sum on arm64/amd64 and runs with 0 allocs/op.
func DecodeBP128Block(dst *[BP128BlockSize]uint32, src []byte, firstSlot uint32, bitWidth uint8) error {
	if bitWidth > 32 {
		return ErrInvalidBitWidth
	}
	need := int(bitWidth) * 16
	if len(src) < need {
		return ErrTruncatedData
	}
	decodeBP128Impl(dst, src[:need], firstSlot, bitWidth)
	return nil
}

// EncodePostingDeltaVarint encodes strictly ascending uint32 slots into dst[:0]
// using first-value + delta-minus-1 uvarint encoding (0 allocs/op when cap(dst) suffices).
func EncodePostingDeltaVarint(dst []byte, slots []uint32) []byte {
	dst = dst[:0]
	if len(slots) == 0 {
		return dst
	}
	prev := slots[0]
	dst = appendUvarint32(dst, prev)
	for i := 1; i < len(slots); i++ {
		cur := slots[i]
		dst = appendUvarint32(dst, cur-prev-1)
		prev = cur
	}
	return dst
}

// DecodePostingDeltaVarint decodes count strictly ascending uint32 slots from src
// into dst[:0] with 0 allocs/op when cap(dst) >= count.
func DecodePostingDeltaVarint(dst []uint32, src []byte, count int) ([]uint32, error) {
	dst = dst[:0]
	if count == 0 {
		return dst, nil
	}
	if cap(dst) < count {
		dst = make([]uint32, 0, count)
	}
	v, n, ok := readUvarint32(src)
	if !ok {
		return dst, ErrTruncatedData
	}
	src = src[n:]
	prev := v
	dst = append(dst, prev)

	for i := 1; i < count; i++ {
		if len(src) == 0 {
			return dst, ErrTruncatedData
		}
		b := src[0]
		if b < 0x80 {
			src = src[1:]
			delta := uint32(b)
			next := prev + delta + 1
			if next <= prev {
				return dst, ErrCorruptFile
			}
			prev = next
			dst = append(dst, prev)
			continue
		}
		d, sz, ok := readUvarint32(src)
		if !ok {
			return dst, ErrTruncatedData
		}
		src = src[sz:]
		next := prev + d + 1
		if next <= prev {
			return dst, ErrCorruptFile
		}
		prev = next
		dst = append(dst, prev)
	}
	return dst, nil
}

// EncodeTrigramsInto encodes a sorted, deduplicated uint32 trigram slice into dst[:0]
// with a leading length uvarint followed by delta-minus-1 uvarints (0 allocs/op warm).
func EncodeTrigramsInto(dst []byte, trgms []uint32) []byte {
	dst = dst[:0]
	dst = appendUvarint32(dst, uint32(len(trgms)))
	if len(trgms) == 0 {
		return dst
	}
	prev := trgms[0]
	dst = appendUvarint32(dst, prev)
	for i := 1; i < len(trgms); i++ {
		cur := trgms[i]
		dst = appendUvarint32(dst, cur-prev-1)
		prev = cur
	}
	return dst
}

// DecodeTrigramsInto decodes a trigram slice written by EncodeTrigramsInto into dst[:0]
// with 0 allocs/op when cap(dst) is sufficient.
func DecodeTrigramsInto(dst []uint32, src []byte) ([]uint32, error) {
	dst = dst[:0]
	cnt, n, ok := readUvarint32(src)
	if !ok {
		return dst, ErrTruncatedData
	}
	src = src[n:]
	if cnt == 0 {
		if len(src) != 0 {
			return dst, ErrCorruptFile
		}
		return dst, nil
	}
	// Each remaining trigram requires at least 1 byte.
	if uint64(cnt) > uint64(len(src)) {
		return dst, ErrTruncatedData
	}
	dst, err := DecodePostingDeltaVarint(dst, src, int(cnt))
	if err != nil {
		return dst, err
	}
	return dst, nil
}

// appendUvarint32 appends a 32-bit unsigned varint with a 1-byte fast path.
func appendUvarint32(dst []byte, x uint32) []byte {
	if x < 0x80 {
		return append(dst, byte(x))
	}
	for x >= 0x80 {
		dst = append(dst, byte(x)|0x80)
		x >>= 7
	}
	return append(dst, byte(x))
}

// readUvarint32 decodes a uint32 varint with overflow and truncation checks.
func readUvarint32(src []byte) (uint32, int, bool) {
	if len(src) == 0 {
		return 0, 0, false
	}
	if b0 := src[0]; b0 < 0x80 {
		return uint32(b0), 1, true
	}
	var x uint32
	var s uint
	for i := 0; i < len(src) && i < binary.MaxVarintLen32; i++ {
		b := src[i]
		if b < 0x80 {
			if i == binary.MaxVarintLen32-1 && b > 0x0F {
				return 0, 0, false
			}
			return x | uint32(b)<<s, i + 1, true
		}
		x |= uint32(b&0x7F) << s
		s += 7
	}
	return 0, 0, false
}

// --- Portable scalar reference kernels (used directly & as differential oracle) ---

// gallopLowerBound returns the smallest index idx in [lo, len(b)) with b[idx] >= target,
// or len(b) if all elements are < target.
func gallopLowerBound(b []uint32, lo int, target uint32) int {
	n := len(b)
	if lo >= n || b[lo] >= target {
		return lo
	}
	step := 1
	prev := lo
	cur := lo + 1
	for cur < n && b[cur] < target {
		prev = cur
		step <<= 1
		cur += step
	}
	hi := cur
	if hi > n {
		hi = n
	}
	lo = prev + 1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if b[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func intersectSortedUint32CountScalar(a, b []uint32) int {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	// Galloping for skewed inputs.
	if len(b) >= 32 && len(a)*8 <= len(b) {
		count := 0
		j := 0
		nb := len(b)
		for i := 0; i < len(a); i++ {
			target := a[i]
			j = gallopLowerBound(b, j, target)
			if j >= nb {
				break
			}
			if b[j] == target {
				count++
				j++
			}
		}
		return count
	}
	return intersectSortedUint32CountMergeScalar(a, b)
}

func intersectSortedUint32CountMergeScalar(a, b []uint32) int {
	count := 0
	i, j := 0, 0
	na, nb := len(a), len(b)
	for i < na && j < nb {
		va, vb := a[i], b[j]
		if va == vb {
			count++
			i++
			j++
		} else if va < vb {
			i++
		} else {
			j++
		}
	}
	return count
}

func intersectSortedUint32IntoScalar(dst, a, b []uint32) []uint32 {
	return intersectSortedUint32AppendScalar(dst[:0], a, b)
}

func intersectSortedUint32AppendScalar(dst, a, b []uint32) []uint32 {
	if len(a) == 0 || len(b) == 0 {
		return dst
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(b) >= 32 && len(a)*8 <= len(b) {
		j := 0
		nb := len(b)
		for i := 0; i < len(a); i++ {
			target := a[i]
			j = gallopLowerBound(b, j, target)
			if j >= nb {
				break
			}
			if b[j] == target {
				dst = append(dst, target)
				j++
			}
		}
		return dst
	}
	return intersectSortedUint32AppendMergeScalar(dst, a, b)
}

func intersectSortedUint32AppendMergeScalar(dst, a, b []uint32) []uint32 {
	i, j := 0, 0
	na, nb := len(a), len(b)
	for i < na && j < nb {
		va, vb := a[i], b[j]
		if va == vb {
			dst = append(dst, va)
			i++
			j++
		} else if va < vb {
			i++
		} else {
			j++
		}
	}
	return dst
}

// encodeBP128BlockScalar encodes 128 strictly ascending uint32 slots in 4-lane vertical
// BP128 delta-minus-1 format.
func encodeBP128BlockScalar(dst []byte, slots *[BP128BlockSize]uint32) (uint8, []byte) {
	var deltas [BP128BlockSize]uint32
	deltas[0] = 0
	var orAll uint32
	prev := slots[0]
	for i := 1; i < BP128BlockSize; i++ {
		cur := slots[i]
		d := cur - prev - 1
		deltas[i] = d
		orAll |= d
		prev = cur
	}
	bw := uint8(bits.Len32(orAll))
	if bw == 0 {
		return 0, dst[:0]
	}

	outBytes := int(bw) * 16
	if cap(dst) < outBytes {
		dst = make([]byte, outBytes)
	} else {
		dst = dst[:outBytes]
		clear(dst)
	}

	if bw == 32 {
		for i := 0; i < BP128BlockSize; i++ {
			binary.LittleEndian.PutUint32(dst[i*4:i*4+4], deltas[i])
		}
		return 32, dst
	}

	var words [32 * 4]uint32
	b := uint(bw)
	for t := 0; t < 32; t++ {
		bitPos := uint(t) * b
		wIdx := bitPos >> 5
		shift := bitPos & 31
		baseW := wIdx * 4
		baseD := t * 4
		v0, v1, v2, v3 := deltas[baseD], deltas[baseD+1], deltas[baseD+2], deltas[baseD+3]
		words[baseW] |= v0 << shift
		words[baseW+1] |= v1 << shift
		words[baseW+2] |= v2 << shift
		words[baseW+3] |= v3 << shift
		if shift+b > 32 {
			rshift := 32 - shift
			nextW := baseW + 4
			words[nextW] |= v0 >> rshift
			words[nextW+1] |= v1 >> rshift
			words[nextW+2] |= v2 >> rshift
			words[nextW+3] |= v3 >> rshift
		}
	}

	numWords := int(bw) * 4
	for i := 0; i < numWords; i++ {
		binary.LittleEndian.PutUint32(dst[i*4:i*4+4], words[i])
	}
	return bw, dst
}

// decodeBP128BlockScalar decodes 128 uint32 slots from 4-lane vertical BP128 format.
func decodeBP128BlockScalar(dst *[BP128BlockSize]uint32, src []byte, firstSlot uint32, bitWidth uint8) {
	if bitWidth == 0 {
		for i := 0; i < BP128BlockSize; i++ {
			dst[i] = firstSlot + uint32(i)
		}
		return
	}
	if bitWidth == 32 {
		prev := firstSlot
		dst[0] = prev
		for i := 1; i < BP128BlockSize; i++ {
			d := binary.LittleEndian.Uint32(src[i*4 : i*4+4])
			prev += d + 1
			dst[i] = prev
		}
		return
	}

	b := uint(bitWidth)
	mask := (uint32(1) << b) - 1
	numWords := int(bitWidth) * 4
	var words [32 * 4]uint32
	for i := 0; i < numWords; i++ {
		words[i] = binary.LittleEndian.Uint32(src[i*4 : i*4+4])
	}

	// Unpack 4 lanes per step and apply delta-minus-1 prefix sum.
	prev := firstSlot
	for t := 0; t < 32; t++ {
		bitPos := uint(t) * b
		wIdx := bitPos >> 5
		shift := bitPos & 31
		baseW := wIdx * 4
		d0 := (words[baseW] >> shift) & mask
		d1 := (words[baseW+1] >> shift) & mask
		d2 := (words[baseW+2] >> shift) & mask
		d3 := (words[baseW+3] >> shift) & mask
		if shift+b > 32 {
			rshift := 32 - shift
			nextW := baseW + 4
			d0 = ((words[baseW] >> shift) | (words[nextW] << rshift)) & mask
			d1 = ((words[baseW+1] >> shift) | (words[nextW+1] << rshift)) & mask
			d2 = ((words[baseW+2] >> shift) | (words[nextW+2] << rshift)) & mask
			d3 = ((words[baseW+3] >> shift) | (words[nextW+3] << rshift)) & mask
		}
		baseD := t * 4
		if t == 0 {
			dst[0] = prev
		} else {
			prev += d0 + 1
			dst[baseD] = prev
		}
		prev += d1 + 1
		dst[baseD+1] = prev
		prev += d2 + 1
		dst[baseD+2] = prev
		prev += d3 + 1
		dst[baseD+3] = prev
	}
}
