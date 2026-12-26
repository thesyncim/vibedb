package jsonb

import (
	"encoding/binary"
	"unicode/utf8"
)

// Validate checks that b is exactly one canonical encoded value: every
// offset in bounds and monotonic, keys sorted and unique, strings valid
// UTF-8 without NUL, numbers within numeric's bounds and in their unique
// form. It is the trust boundary: bytes read from a wire or a file pass
// Validate before any accessor sees them. It allocates nothing.
func Validate(b []byte) error {
	if !validValue(b, DefaultMaxDepth) {
		return errCorrupt
	}
	return nil
}

func uvarint(b []byte) (uint64, int, bool) {
	u, k := binary.Uvarint(b)
	if k <= 0 || k != uvarintLen(u) {
		return 0, 0, false
	}
	return u, k, true
}

func validString(s []byte) bool {
	if len(s) >= 16 {
		return validStringLong(s)
	}
	for _, c := range s {
		if c == 0 || c >= utf8.RuneSelf {
			for j := 0; j < len(s); j++ {
				if s[j] == 0 {
					return false
				}
			}
			return utf8.Valid(s)
		}
	}
	return true
}

func validStringScalar(s []byte) bool {
	i := 0
	for i+8 <= len(s) {
		x := binary.LittleEndian.Uint64(s[i:])
		if ((x-lsb)&^x|x)&msb != 0 {
			break
		}
		i += 8
	}
	for j := i; j < len(s); j++ {
		if s[j] == 0 {
			return false
		}
	}
	return utf8.Valid(s[i:])
}

func validValue(b []byte, depth int) bool {
	if len(b) == 0 {
		return false
	}
	tag := b[0]
	switch tag & 0xf0 {
	case 0x00:
		return len(b) == 1 && tag <= tagTrue
	case tagSmallInt:
		return len(b) == 1
	case tagInt:
		n := int(tag & 0x0f)
		if n < 1 || n > 8 || len(b) != 1+n {
			return false
		}
		v := decodeNumber(b).i
		return intSize(v) == len(b)
	case tagDecimal:
		return tag == tagDecimal && validDecimal(b)
	case tagScaled:
		scale := int(tag & 0x0f)
		_, k, ok := uvarint(b[1:])
		return scale != 0 && ok && 1+k == len(b)
	case tagShortStr:
		return len(b) == 1+int(tag&0x0f) && validString(b[1:])
	case tagString:
		if tag != tagString {
			return false
		}
		l, k, ok := uvarint(b[1:])
		if !ok || l < 16 || l != uint64(len(b)-1-k) {
			return false
		}
		return validString(b[1+k:])
	case tagArray:
		return validArray(b, depth)
	case tagObject:
		return validObject(b, depth)
	}
	return false
}

func validDecimal(b []byte) bool {
	p := 1
	hdr, k, ok := uvarint(b[p:])
	if !ok {
		return false
	}
	p += k
	pt, k, ok := uvarint(b[p:])
	if !ok {
		return false
	}
	p += k
	n, k, ok := uvarint(b[p:])
	if !ok {
		return false
	}
	p += k
	if n > uint64(2*(len(b)-p)) || uint64(len(b)-p) != (n+1)/2 {
		return false
	}
	scale := hdr >> 1
	neg := hdr&1 == 1
	point := unzigzag(pt)
	if scale > maxDisplayScale {
		return false
	}
	packed := b[p:]
	nd := int(n)
	for i, c := range packed {
		if c>>4 > 9 || c&0xf > 9 {
			return false
		}
		if i == len(packed)-1 && nd%2 == 1 && c&0xf != 0 {
			return false
		}
	}
	if nd == 0 {
		// Zero with up to 15 fraction digits is a scaled integer.
		return !neg && point == 0 && scale > maxScaledScale
	}
	v := numView{neg: neg, point: int(point), scale: int(scale), n: nd, packed: packed}
	if v.digit(0) == 0 || v.digit(nd-1) == 0 {
		return false
	}
	if point < -maxDisplayScale || point > maxWeightDigits || int64(nd)-point > int64(scale) {
		return false
	}
	// The integer and scaled forms are mandatory when they apply.
	if scale <= maxScaledScale && int64(point)+int64(scale) <= 19 {
		var digits [20]byte
		for i := 0; i < nd; i++ {
			digits[i] = '0' + v.digit(i)
		}
		d := decimal{neg: neg, point: int(point), scale: int(scale), digits: digits[:nd]}
		if _, ok := d.mantissa(); ok {
			return false
		}
	}
	return true
}

func validArray(b []byte, depth int) bool {
	if depth <= 0 {
		return false
	}
	code := b[0] & 0x0f
	if code > 3 {
		return false
	}
	count, k, ok := uvarint(b[1:])
	if !ok || count > uint64(len(b)) {
		return false
	}
	n, w := int(count), widthOf(code)
	table := 1 + k
	data := table + n*w
	if data > len(b) {
		return false
	}
	size := len(b) - data
	if widthCode(size) != code {
		return false
	}
	prev := 0
	for i := 0; i < n; i++ {
		end := readOffset(b[table+i*w:], w)
		if end <= prev || end > size {
			return false
		}
		if !validValue(b[data+prev:data+end], depth-1) {
			return false
		}
		prev = end
	}
	return prev == size
}

func validObject(b []byte, depth int) bool {
	if depth <= 0 {
		return false
	}
	code := b[0] & 0x0f
	if code > 3 {
		return false
	}
	count, k, ok := uvarint(b[1:])
	if !ok || count > uint64(len(b)) {
		return false
	}
	n, w := int(count), widthOf(code)
	table := 1 + k
	keys := table + 2*n*w
	if keys > len(b) {
		return false
	}
	keyBytes := 0
	if n > 0 {
		keyBytes = readOffset(b[table+(n-1)*w:], w)
	}
	if keyBytes > len(b)-keys {
		return false
	}
	vals := keys + keyBytes
	valBytes := len(b) - vals
	if widthCode(max(keyBytes, valBytes)) != code {
		return false
	}
	var prevKey []byte
	kprev, vprev := 0, 0
	for i := 0; i < n; i++ {
		kend := readOffset(b[table+i*w:], w)
		vend := readOffset(b[table+(n+i)*w:], w)
		if kend < kprev || kend > keyBytes || vend <= vprev || vend > valBytes {
			return false
		}
		key := b[keys+kprev : keys+kend]
		if !validString(key) || (i > 0 && keyCompareBytes(prevKey, key) >= 0) {
			return false
		}
		if !validValue(b[vals+vprev:vals+vend], depth-1) {
			return false
		}
		prevKey, kprev, vprev = key, kend, vend
	}
	return kprev == keyBytes && vprev == valBytes
}
