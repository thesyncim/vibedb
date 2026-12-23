package orderedkey

import "slices"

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

	// Count decimal digits (1..19) without division.
	var digits int
	switch {
	case u < 10:
		digits = 1
	case u < 100:
		digits = 2
	case u < 1_000:
		digits = 3
	case u < 10_000:
		digits = 4
	case u < 100_000:
		digits = 5
	case u < 1_000_000:
		digits = 6
	case u < 10_000_000:
		digits = 7
	case u < 100_000_000:
		digits = 8
	case u < 1_000_000_000:
		digits = 9
	case u < 10_000_000_000:
		digits = 10
	case u < 100_000_000_000:
		digits = 11
	case u < 1_000_000_000_000:
		digits = 12
	case u < 10_000_000_000_000:
		digits = 13
	case u < 100_000_000_000_000:
		digits = 14
	case u < 1_000_000_000_000_000:
		digits = 15
	case u < 10_000_000_000_000_000:
		digits = 16
	case u < 100_000_000_000_000_000:
		digits = 17
	case u < 1_000_000_000_000_000_000:
		digits = 18
	default:
		digits = 19
	}

	// Preserve original decimal exponent (= digits), then strip trailing zeros
	// and align base-100 pairs from the most significant digit.
	adjExp := byte(digits)
	sig := digits
	for u%10 == 0 {
		u /= 10
		sig--
	}
	pairCount := (sig + 1) >> 1

	var pairs [10]byte
	i := pairCount - 1
	if sig&1 == 1 {
		// Handle odd trailing digit without multiplying u by 10 (prevents
		// uint64 overflow on 19-digit magnitudes including math.MinInt64).
		q := u / 10
		pairs[i] = byte((u-q*10)*10+1) ^ xorMask
		u = q
		i--
	}
	for ; i >= 0; i-- {
		q := u / 100
		pairs[i] = byte(u-q*100+1) ^ xorMask
		u = q
	}

	total := 5 + pairCount
	start := len(dst)
	if cap(dst)-start < total {
		dst = slices.Grow(dst, total)
	}
	out := dst[start : start+total]
	out[0] = tagNumber
	out[1] = sign
	out[2] = (expHeaderZero + 1) ^ xorMask
	out[3] = adjExp ^ xorMask
	copy(out[4:4+pairCount], pairs[:pairCount])
	out[4+pairCount] = xorMask
	return dst[:start+total]
}
