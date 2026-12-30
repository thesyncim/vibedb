package storeio

import "github.com/thesyncim/vibecodec/primaryleaf"

// CanonicalIntMaxDigits is the digit cap that makes the int64 fit proof
// one-directional.
const CanonicalIntMaxDigits = primaryleaf.CanonicalIntMaxDigits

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

// CanonicalIntValue delegates to github.com/thesyncim/vibecodec/primaryleaf.
func CanonicalIntValue(spelling []byte) (int64, bool) {
	return primaryleaf.CanonicalIntValue(spelling)
}

// exactDecimalInt64Value delegates to github.com/thesyncim/vibecodec/primaryleaf.
func exactDecimalInt64Value(spelling []byte) (int64, bool) {
	return primaryleaf.ExactDecimalInt64Value(spelling)
}

// AppendCanonicalInt delegates to github.com/thesyncim/vibecodec/primaryleaf.
func AppendCanonicalInt(dst []byte, v int64) []byte {
	return primaryleaf.AppendCanonicalInt(dst, v)
}

// appendCanonicalUint6 delegates to github.com/thesyncim/vibecodec/primaryleaf.
func appendCanonicalUint6(dst []byte, v uint64) []byte {
	return primaryleaf.AppendCanonicalUint6(dst, v)
}

// appendFixedUint8 delegates to github.com/thesyncim/vibecodec/primaryleaf.
func appendFixedUint8(dst []byte, v uint32) []byte {
	return primaryleaf.AppendFixedUint8(dst, v)
}

// AppendZigzagVarint delegates to github.com/thesyncim/vibecodec/primaryleaf.
func AppendZigzagVarint(dst []byte, v int64) []byte {
	return primaryleaf.AppendZigzagVarint(dst, v)
}

// DecodeZigzagVarint delegates to github.com/thesyncim/vibecodec/primaryleaf.
func DecodeZigzagVarint(b []byte) (v int64, n int) {
	return primaryleaf.DecodeZigzagVarint(b)
}
