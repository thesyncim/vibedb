package storeio

import (
	"github.com/thesyncim/vibecodec/compactstream"
)

// CanonicalIntMaxDigits is the digit cap that makes the int64 fit proof
// one-directional.
const CanonicalIntMaxDigits = compactstream.CanonicalIntMaxDigits

const canonicalDecimalPairs = "" +
	"00010203040506070809" +
	"10111213141516171819" +
	"20212223242526272829" +
	"30313233343536373839" +
	"40414243444546474849" +
	"50515253545556575859" +
	"60616263646566676869" +
	"70717273747576777879" +
	"80818283848586878889" +
	"90919293949596979899"

// CanonicalIntValue delegates to github.com/thesyncim/vibecodec/compactstream.
func CanonicalIntValue(spelling []byte) (int64, bool) {
	return compactstream.CanonicalIntValue(spelling)
}

// exactDecimalInt64Value delegates to github.com/thesyncim/vibecodec/compactstream.
func exactDecimalInt64Value(spelling []byte) (int64, bool) {
	return compactstream.ExactDecimalInt64Value(spelling)
}

// AppendCanonicalInt delegates to github.com/thesyncim/vibecodec/compactstream.
func AppendCanonicalInt(dst []byte, v int64) []byte {
	return compactstream.AppendCanonicalInt(dst, v)
}

// appendCanonicalUint6 delegates to github.com/thesyncim/vibecodec/compactstream.
func appendCanonicalUint6(dst []byte, v uint64) []byte {
	return compactstream.AppendCanonicalUint6(dst, v)
}

// appendFixedUint8 delegates to github.com/thesyncim/vibecodec/compactstream.
func appendFixedUint8(dst []byte, v uint32) []byte {
	return compactstream.AppendFixedUint8(dst, v)
}

// AppendZigzagVarint delegates to github.com/thesyncim/vibecodec/compactstream.
func AppendZigzagVarint(dst []byte, v int64) []byte {
	return compactstream.AppendZigzagVarint(dst, v)
}

// DecodeZigzagVarint delegates to github.com/thesyncim/vibecodec/compactstream.
func DecodeZigzagVarint(b []byte) (v int64, n int) {
	return compactstream.DecodeZigzagVarint(b)
}
