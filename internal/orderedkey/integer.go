package orderedkey

// SmallInteger recognizes an ascending, single numeric component with at
// most 18 integer digits. Larger magnitudes, fractional numbers and composite
// keys take the normal encoded-key path. Operate on packed digit pairs so a
// native point lookup never needs to format or parse a decimal string.
func SmallInteger(key string) (int64, bool) {
	if len(key) < 2 || key[0] != tagNumber {
		return 0, false
	}
	if key[1] == tagNumberZero {
		return 0, len(key) == 2
	}
	if len(key) < 6 || len(key) > 14 {
		return 0, false
	}
	mask := byte(0)
	if key[1] == tagNumberNegative {
		mask = 0xff
	} else if key[1] != tagNumberPositive {
		return 0, false
	}
	if key[2]^mask != expHeaderZero+1 || key[len(key)-1] != mask {
		return 0, false
	}
	digits := int(key[3] ^ mask)
	if digits < 1 || digits > 18 || 2*(len(key)-5) > digits+1 {
		return 0, false
	}
	var v int64
	for i := 4; i < len(key)-1; i++ {
		pair := (key[i] ^ mask) - 1
		if pair >= 100 || i == 4 && pair < 10 || i == len(key)-2 && pair == 0 {
			return 0, false
		}
		v = v*100 + int64(pair)
		digits -= 2
	}
	if digits == -1 {
		if v%10 != 0 {
			return 0, false
		}
		v /= 10
	}
	if digits > 0 {
		v *= int64(pow10Uint64[digits])
	}
	if mask != 0 {
		v = -v
	}
	return v, true
}
