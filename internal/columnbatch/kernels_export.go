package columnbatch

// Slice-level forms of the stripe codec's bit-packing kernels, for codecs that
// keep their own column layout. Every packed stream is little-endian and
// least-significant-bit first, exactly as the stripe codec writes it.

// PackedByteLen returns the byte length of count values packed at bitWidth bits.
func PackedByteLen(count, bitWidth int) int { return packedByteLen(count, bitWidth) }

// PackFORInt64 appends vals as frame-of-reference offsets from base packed at
// bw bits. Every value must satisfy uint64(v)-uint64(base) < 1<<bw.
func PackFORInt64(dst []byte, vals []int64, base int64, bw int) []byte {
	var none Column
	if len(vals) == 0 {
		return dst
	}
	return packFORInt64(dst, &none, vals, vals[0], base, bw)
}

// UnpackFORInt64 fills dst from PackedByteLen(len(dst), bw) bytes of packed.
func UnpackFORInt64(dst []int64, packed []byte, base int64, bw int) {
	unpackFORInt64(dst, packed, base, bw)
}

// PackDeltaInt64 appends the len(vals)-1 successive differences of vals, each
// offset by minDelta and packed at bw bits. vals[0] travels separately.
func PackDeltaInt64(dst []byte, vals []int64, minDelta int64, bw int) []byte {
	var none Column
	if len(vals) == 0 {
		return dst
	}
	return packDeltaInt64(dst, &none, vals, vals[0], minDelta, bw)
}

// UnpackDeltaInt64 fills dst starting from first, reading
// PackedByteLen(len(dst)-1, bw) bytes of packed differences.
func UnpackDeltaInt64(dst []int64, packed []byte, first, minDelta int64, bw int) {
	unpackDeltaInt64(dst, packed, first, minDelta, bw)
}
