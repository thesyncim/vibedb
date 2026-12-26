package orderedkey

import (
	"math/bits"
	"slices"
)

var pow10Uint64 = [20]uint64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
	1_000_000_000_000,
	10_000_000_000_000,
	100_000_000_000_000,
	1_000_000_000_000_000,
	10_000_000_000_000_000,
	100_000_000_000_000_000,
	1_000_000_000_000_000_000,
	10_000_000_000_000_000_000,
}

// AppendInt64Ascending appends the exact canonical ascending orderedkey
// encoding of v to dst without formatting v as decimal ASCII or allocating.
//
// Its output is byte-for-byte identical to:
//
//	AppendNumber(dst, strconv.AppendInt(nil, v, 10), Ascending)
//
// for every int64 in [math.MinInt64, math.MaxInt64].
func AppendInt64Ascending(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, tagNumber, tagNumberZero)
	}
	var u uint64
	sign := byte(tagNumberPositive)
	xorMask := byte(0)
	if v < 0 {
		sign = tagNumberNegative
		xorMask = 0xff
		u = uint64(-v)
	} else {
		u = uint64(v)
	}

	// Branchless decimal digit count (1..19) via bit-length approximation.
	digits := (bits.Len64(u) * 1233) >> 12
	if u >= pow10Uint64[digits] {
		digits++
	}

	// Preserve original decimal exponent (= digits), then strip trailing zeros
	// two at a time first and align base-100 pairs from the most significant digit.
	adjExp := byte(digits)
	sig := digits
	for {
		q := u / 100
		if u-q*100 != 0 {
			break
		}
		u = q
		sig -= 2
	}
	if q := u / 10; u-q*10 == 0 {
		u = q
		sig--
	}
	pairCount := (sig + 1) >> 1

	total := 5 + pairCount
	start := len(dst)
	if cap(dst)-start < total {
		dst = slices.Grow(dst, total)
	}
	out := dst[start : start+total]
	_ = out[total-1]
	out[0] = tagNumber
	out[1] = sign
	out[2] = (expHeaderZero + 1) ^ xorMask
	out[3] = adjExp ^ xorMask
	out[4+pairCount] = xorMask

	i := pairCount - 1
	if sig&1 == 1 {
		// Handle odd trailing digit without multiplying u by 10 (prevents
		// uint64 overflow on 19-digit magnitudes including math.MinInt64).
		q := u / 10
		out[4+i] = byte((u-q*10)*10+1) ^ xorMask
		u = q
		i--
	}
	for ; i >= 0; i-- {
		q := u / 100
		out[4+i] = byte(u-q*100+1) ^ xorMask
		u = q
	}
	return dst[:start+total]
}
