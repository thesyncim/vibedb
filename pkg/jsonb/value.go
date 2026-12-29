package jsonb

import (
	"bytes"
	"encoding/binary"
	"strconv"
)

// Value is one encoded value, read in place. Accessors return views into
// the same bytes and allocate nothing. A Value must have passed Validate
// (or come from Encode); accessors on other bytes may return wrong results
// but never read outside the slice.
type Value []byte

// Kind reports the value's kind.
func (v Value) Kind() Kind {
	if len(v) == 0 {
		return Invalid
	}
	switch v[0] & 0xf0 {
	case 0x00:
		switch v[0] {
		case tagNull:
			return Null
		case tagFalse, tagTrue:
			return Bool
		}
	case tagSmallInt, tagInt, tagDecimal, tagScaled:
		return Number
	case tagShortStr, tagString:
		return String
	case tagArray:
		return Array
	case tagObject:
		return Object
	}
	return Invalid
}

// Bool returns a boolean's value.
func (v Value) Bool() (bool, bool) {
	if len(v) == 1 && (v[0] == tagTrue || v[0] == tagFalse) {
		return v[0] == tagTrue, true
	}
	return false, false
}

// Str returns a string's bytes.
func (v Value) Str() ([]byte, bool) {
	if len(v) == 0 {
		return nil, false
	}
	switch v[0] & 0xf0 {
	case tagShortStr:
		return v[1:], true
	case tagString:
		_, k := binary.Uvarint(v[1:])
		if k <= 0 {
			return nil, false
		}
		return v[1+k:], true
	}
	return nil, false
}

// Int64 returns a number that is an integer shown without a fraction.
func (v Value) Int64() (int64, bool) {
	if len(v) == 0 || (v[0]&0xf0 != tagSmallInt && v[0]&0xf0 != tagInt) {
		return 0, false
	}
	return decodeNumber(v).i, true
}

// Float64 returns a number's nearest float64.
func (v Value) Float64() (float64, bool) {
	if v.Kind() != Number {
		return 0, false
	}
	n := decodeNumber(v)
	if n.isInt && n.iscale == 0 {
		return float64(n.i), true
	}
	var buf [64]byte
	if n.isInt {
		f, err := strconv.ParseFloat(string(appendScaledText(buf[:0], n.i, n.iscale)), 64)
		return f, err == nil
	}
	f, err := strconv.ParseFloat(string(appendNumberSci(buf[:0], n)), 64)
	return f, err == nil
}

func appendNumberSci(dst []byte, n numView) []byte {
	if n.n == 0 {
		return append(dst, '0')
	}
	if n.neg {
		dst = append(dst, '-')
	}
	dst = append(dst, '0', '.')
	for k := 0; k < n.n && k < 40; k++ {
		dst = append(dst, '0'+n.digit(k))
	}
	dst = append(dst, 'e')
	return strconv.AppendInt(dst, int64(n.point), 10)
}

// header returns a container's count, offset width and the offset table
// start.
func (v Value) header() (count, w, table int, ok bool) {
	if len(v) < 2 {
		return 0, 0, 0, false
	}
	u, k := binary.Uvarint(v[1:])
	if k <= 0 || u > uint64(len(v)) {
		return 0, 0, 0, false
	}
	return int(u), widthOf(v[0] & 0x03), 1 + k, true
}

// Len returns the element count of an array or the pair count of an object.
func (v Value) Len() int {
	if k := v.Kind(); k != Array && k != Object {
		return 0
	}
	n, _, _, ok := v.header()
	if !ok {
		return 0
	}
	return n
}

// span reads entry i of an offset table and returns [start, end).
func span(v Value, table, w, i int) (int, int, bool) {
	at := table + i*w
	if at+w > len(v) {
		return 0, 0, false
	}
	end := readOffset(v[at:], w)
	start := 0
	if i > 0 {
		start = readOffset(v[at-w:], w)
	}
	if start > end {
		return 0, 0, false
	}
	return start, end, true
}

// Index returns array element i; negative i counts from the end, as
// PostgreSQL's -> does.
func (v Value) Index(i int) (Value, bool) {
	if len(v) == 0 || v[0]&0xf0 != tagArray {
		return nil, false
	}
	n, w, table, ok := v.header()
	if !ok {
		return nil, false
	}
	if i < 0 {
		i += n
	}
	if i < 0 || i >= n {
		return nil, false
	}
	data := table + n*w
	s, e, ok := span(v, table, w, i)
	if !ok || data+e > len(v) {
		return nil, false
	}
	return v[data+s : data+e], true
}

// Element implements PostgreSQL's jsonb -> integer: Index on an array,
// and a scalar root reads as a one-element array, so 0 and -1 return it.
func (v Value) Element(i int) (Value, bool) {
	switch v.Kind() {
	case Array:
		return v.Index(i)
	case Object, Invalid:
		return nil, false
	}
	if i == 0 || i == -1 {
		return v, true
	}
	return nil, false
}

// objectRegions returns an object's layout.
func (v Value) objectRegions() (n, w, table, keys, vals int, ok bool) {
	if len(v) == 0 || v[0]&0xf0 != tagObject {
		return
	}
	n, w, table, ok = v.header()
	if !ok {
		return
	}
	keys = table + 2*n*w
	if keys > len(v) {
		return n, w, table, 0, 0, false
	}
	keyBytes := 0
	if n > 0 {
		keyBytes = readOffset(v[table+(n-1)*w:], w)
	}
	vals = keys + keyBytes
	if vals > len(v) {
		return n, w, table, 0, 0, false
	}
	return n, w, table, keys, vals, true
}

// Pair returns an object's i-th pair in storage order.
func (v Value) Pair(i int) (key []byte, val Value, ok bool) {
	n, w, table, keys, vals, ok := v.objectRegions()
	if !ok || i < 0 || i >= n {
		return nil, nil, false
	}
	ks, ke, ok1 := span(v, table, w, i)
	vs, ve, ok2 := span(v, table+n*w, w, i)
	if !ok1 || !ok2 || keys+ke > vals || vals+ve > len(v) {
		return nil, nil, false
	}
	return v[keys+ks : keys+ke], v[vals+vs : vals+ve], true
}

// Get returns an object's value for key, by binary search.
func (v Value) Get(key []byte) (Value, bool) { return get(v, key) }

// GetString is Get with a string key.
func (v Value) GetString(key string) (Value, bool) { return get(v, key) }

func get[K ~string | ~[]byte](v Value, key K) (Value, bool) {
	n, w, table, keys, vals, ok := v.objectRegions()
	if !ok {
		return nil, false
	}
	lo, hi := 0, n
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		ks, ke, ok := span(v, table, w, m)
		if !ok || keys+ke > vals {
			return nil, false
		}
		c := keyCompare(v[keys+ks:keys+ke], key)
		if c == 0 {
			vs, ve, ok := span(v, table+n*w, w, m)
			if !ok || vals+ve > len(v) {
				return nil, false
			}
			return v[vals+vs : vals+ve], true
		}
		if c < 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return nil, false
}

// Path follows PostgreSQL's #> path: object members by key, array
// elements by an integer spelled as text (negative counts from the end).
// An empty path returns v.
func (v Value) Path(path [][]byte) (Value, bool) {
	cur := v
	for _, p := range path {
		switch cur.Kind() {
		case Object:
			next, ok := cur.Get(p)
			if !ok {
				return nil, false
			}
			cur = next
		case Array:
			i, ok := parsePathIndex(p)
			if !ok {
				return nil, false
			}
			next, ok := cur.Index(i)
			if !ok {
				return nil, false
			}
			cur = next
		default:
			return nil, false
		}
	}
	return cur, true
}

// parsePathIndex reads an array subscript the way PostgreSQL's strtoint
// does: optional leading whitespace and sign, decimal digits, nothing after.
func parsePathIndex(p []byte) (int, bool) {
	i := 0
	for i < len(p) && (p[i] == ' ' || (p[i] >= '\t' && p[i] <= '\r')) {
		i++
	}
	neg := false
	if i < len(p) && (p[i] == '+' || p[i] == '-') {
		neg = p[i] == '-'
		i++
	}
	if i == len(p) {
		return 0, false
	}
	n := int64(0)
	for ; i < len(p); i++ {
		c := p[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
		if n > 1<<31 {
			return 0, false
		}
	}
	if neg {
		n = -n
	}
	if n > 1<<31-1 || n < -(1<<31) {
		return 0, false
	}
	return int(n), true
}

// Exists implements PostgreSQL's ? operator: an object key, or a string
// element of an array or a string scalar.
func (v Value) Exists(key []byte) bool {
	switch v.Kind() {
	case Object:
		_, ok := v.Get(key)
		return ok
	case Array:
		n := v.Len()
		for i := 0; i < n; i++ {
			e, ok := v.Index(i)
			if !ok {
				return false
			}
			if s, ok := e.Str(); ok && bytes.Equal(s, key) {
				return true
			}
		}
	case String:
		s, _ := v.Str()
		return bytes.Equal(s, key)
	}
	return false
}
