package jsonb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
)

// Keyed objects (tag 0x9c) name their keys by id in a Dict shared by every
// value of a vector, so a key's bytes are stored once per vector rather than
// once per document:
//
//	0x9c: c = w | i<<2, uvarint count, count key ids of width 1<<i,
//	      count value end offsets of width 1<<w, then the values
//
// A Dict lists keys in PostgreSQL's key order, so ids ascend exactly as the
// keys do and a lookup is a binary search over small integers. Arrays and
// plain objects inside a keyed value may hold keyed objects.
const tagKeyed = 0x90

// Dict is a sorted, duplicate-free key dictionary.
type Dict struct {
	data []byte
	ends []uint32
}

var errDict = errors.New("jsonb: key missing from dictionary")

// NewDict builds a dictionary from keys in any order, with duplicates.
func NewDict(keys [][]byte) *Dict {
	sorted := slices.Clone(keys)
	slices.SortFunc(sorted, func(a, b []byte) int { return keyCompare(a, b) })
	sorted = slices.CompactFunc(sorted, func(a, b []byte) bool { return bytes.Equal(a, b) })
	d := &Dict{ends: make([]uint32, len(sorted))}
	for i, k := range sorted {
		d.data = append(d.data, k...)
		d.ends[i] = uint32(len(d.data))
	}
	return d
}

// Len returns the number of keys.
func (d *Dict) Len() int { return len(d.ends) }

// Key returns key id.
func (d *Dict) Key(id int) []byte {
	start := uint32(0)
	if id > 0 {
		start = d.ends[id-1]
	}
	return d.data[start:d.ends[id]]
}

// ID returns key's id.
func (d *Dict) ID(key []byte) (int, bool) { return dictID(d, key) }

// IDString returns key's id.
func (d *Dict) IDString(key string) (int, bool) { return dictID(d, key) }

func dictID[K ~string | ~[]byte](d *Dict, key K) (int, bool) {
	lo, hi := 0, len(d.ends)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		c := keyCompare(d.Key(m), key)
		if c == 0 {
			return m, true
		}
		if c < 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return 0, false
}

// AppendBinary appends the dictionary's serialized form: uvarint count, the
// key lengths as uvarints, then the key bytes.
func (d *Dict) AppendBinary(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(d.ends)))
	prev := uint32(0)
	for _, e := range d.ends {
		dst = binary.AppendUvarint(dst, uint64(e-prev))
		prev = e
	}
	return append(dst, d.data...)
}

// ParseDict reads a serialized dictionary, checking that its keys are valid
// and in order, and returns the bytes after it. The dictionary borrows src.
func ParseDict(src []byte) (*Dict, []byte, error) {
	n, k, ok := uvarint(src)
	if !ok || n > uint64(len(src)) {
		return nil, nil, errCorrupt
	}
	p := k
	d := &Dict{ends: make([]uint32, n)}
	total := uint64(0)
	for i := range d.ends {
		l, k, ok := uvarint(src[p:])
		if !ok {
			return nil, nil, errCorrupt
		}
		p += k
		total += l
		if total > uint64(len(src)) {
			return nil, nil, errCorrupt
		}
		d.ends[i] = uint32(total)
	}
	if uint64(len(src)-p) < total {
		return nil, nil, errCorrupt
	}
	d.data = src[p : p+int(total) : p+int(total)]
	for i := range d.ends {
		key := d.Key(i)
		if !validString(key) || (i > 0 && keyCompare(d.Key(i-1), key) >= 0) {
			return nil, nil, errCorrupt
		}
	}
	return d, src[p+int(total):], nil
}

// CollectKeys appends every object key of v to keys.
func CollectKeys(keys [][]byte, v Value) [][]byte {
	switch v.Kind() {
	case Array:
		n := v.Len()
		for i := 0; i < n; i++ {
			e, _ := v.Index(i)
			keys = CollectKeys(keys, e)
		}
	case Object:
		n := v.Len()
		for i := 0; i < n; i++ {
			k, val, _ := v.Pair(i)
			keys = append(keys, k)
			keys = CollectKeys(keys, val)
		}
	}
	return keys
}

// AppendKeyed appends v with every object rewritten to reference d. Every
// key of v must be in d.
func AppendKeyed(dst []byte, v Value, d *Dict) ([]byte, error) {
	switch v.Kind() {
	case Array:
		n := v.Len()
		start := len(dst)
		dst = append(dst, tagArray)
		dst = binary.AppendUvarint(dst, uint64(n))
		table := len(dst)
		dst = append(dst, make([]byte, 8*n)...)
		data := len(dst)
		for i := 0; i < n; i++ {
			e, _ := v.Index(i)
			var err error
			if dst, err = AppendKeyed(dst, e, d); err != nil {
				return dst[:start], err
			}
			putOffset(dst[table+8*i:], 8, len(dst)-data)
		}
		return compactTable(dst, start, tagArray, table, data, n), nil
	case Object:
		n := v.Len()
		start := len(dst)
		maxID := 0
		for i := 0; i < n; i++ {
			k, _, _ := v.Pair(i)
			id, ok := d.ID(k)
			if !ok {
				return dst, errDict
			}
			maxID = id // ids ascend with the keys
		}
		icode := widthCode(maxID)
		if icode > 2 {
			return dst, errDict
		}
		iw := widthOf(icode)
		dst = append(dst, tagKeyed)
		dst = binary.AppendUvarint(dst, uint64(n))
		ids := len(dst)
		dst = append(dst, make([]byte, n*iw)...)
		for i := 0; i < n; i++ {
			k, _, _ := v.Pair(i)
			id, _ := d.ID(k)
			putOffset(dst[ids+i*iw:], iw, id)
		}
		table := len(dst)
		dst = append(dst, make([]byte, 8*n)...)
		data := len(dst)
		for i := 0; i < n; i++ {
			_, val, _ := v.Pair(i)
			var err error
			if dst, err = AppendKeyed(dst, val, d); err != nil {
				return dst[:start], err
			}
			putOffset(dst[table+8*i:], 8, len(dst)-data)
		}
		dst = compactTable(dst, start, tagKeyed, table, data, n)
		dst[start] |= icode << 2
		return dst, nil
	}
	return append(dst, v...), nil
}

// compactTable rewrites a provisional table of n 8-byte end offsets at
// table to the narrowest width and closes the gap before data.
func compactTable(dst []byte, start int, tag byte, table, data, n int) []byte {
	size := len(dst) - data
	code := widthCode(size)
	w := widthOf(code)
	dst[start] = tag | code
	for i := 0; i < n; i++ {
		putOffset(dst[table+i*w:], w, readOffset(dst[table+8*i:], 8))
	}
	copy(dst[table+n*w:], dst[data:])
	return dst[:table+n*w+size]
}

// Keyed is a value whose objects may reference a Dict. Its accessors mirror
// Value's and allocate nothing.
type Keyed struct {
	B []byte
	D *Dict
}

// Kind reports the value's kind.
func (k Keyed) Kind() Kind {
	if len(k.B) > 0 && k.B[0]&0xf0 == tagKeyed {
		return Object
	}
	return Value(k.B).Kind()
}

type keyedLayout struct {
	n, iw, w, ids, table, data int
}

func (k Keyed) layout() (l keyedLayout, ok bool) {
	b := k.B
	if len(b) < 2 || b[0]&0xf0 != tagKeyed {
		return l, false
	}
	n, c := binary.Uvarint(b[1:])
	if c <= 0 || n > uint64(len(b)) {
		return l, false
	}
	l.n = int(n)
	l.w = widthOf(b[0] & 0x03)
	l.iw = widthOf(b[0] >> 2 & 0x03)
	l.ids = 1 + c
	l.table = l.ids + l.n*l.iw
	l.data = l.table + l.n*l.w
	return l, l.data <= len(b)
}

// Len returns an object's pair count or an array's element count.
func (k Keyed) Len() int {
	if l, ok := k.layout(); ok {
		return l.n
	}
	return Value(k.B).Len()
}

func (k Keyed) value(l keyedLayout, i int) (Keyed, bool) {
	s, e, ok := span(k.B, l.table, l.w, i)
	if !ok || l.data+e > len(k.B) {
		return Keyed{}, false
	}
	return Keyed{B: k.B[l.data+s : l.data+e], D: k.D}, true
}

// Pair returns an object's i-th pair in key order.
func (k Keyed) Pair(i int) ([]byte, Keyed, bool) {
	l, ok := k.layout()
	if !ok {
		key, v, ok := Value(k.B).Pair(i)
		return key, Keyed{B: v, D: k.D}, ok
	}
	if i < 0 || i >= l.n {
		return nil, Keyed{}, false
	}
	id := readOffset(k.B[l.ids+i*l.iw:], l.iw)
	if k.D == nil || id >= k.D.Len() {
		return nil, Keyed{}, false
	}
	v, ok := k.value(l, i)
	return k.D.Key(id), v, ok
}

// GetID returns a keyed object's value for dictionary id: a binary search
// over the object's small integer ids.
func (k Keyed) GetID(id int) (Keyed, bool) {
	l, ok := k.layout()
	if !ok {
		return Keyed{}, false
	}
	lo, hi := 0, l.n
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		got := readOffset(k.B[l.ids+m*l.iw:], l.iw)
		if got == id {
			return k.value(l, m)
		}
		if got < id {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return Keyed{}, false
}

// Get returns an object's value for key.
func (k Keyed) Get(key []byte) (Keyed, bool) { return keyedGet(k, key) }

// GetString returns an object's value for key.
func (k Keyed) GetString(key string) (Keyed, bool) { return keyedGet(k, key) }

func keyedGet[K ~string | ~[]byte](k Keyed, key K) (Keyed, bool) {
	if len(k.B) > 0 && k.B[0]&0xf0 == tagObject {
		v, ok := get(Value(k.B), key)
		return Keyed{B: v, D: k.D}, ok
	}
	if k.D == nil {
		return Keyed{}, false
	}
	id, ok := dictID(k.D, key)
	if !ok {
		return Keyed{}, false
	}
	return k.GetID(id)
}

// Index returns array element i (negative counts from the end).
func (k Keyed) Index(i int) (Keyed, bool) {
	v, ok := Value(k.B).Index(i)
	return Keyed{B: v, D: k.D}, ok
}

// Element is PostgreSQL's -> integer.
func (k Keyed) Element(i int) (Keyed, bool) {
	if k.Kind() == Object {
		return Keyed{}, false
	}
	v, ok := Value(k.B).Element(i)
	return Keyed{B: v, D: k.D}, ok
}

// Path follows PostgreSQL's #> path.
func (k Keyed) Path(path [][]byte) (Keyed, bool) {
	cur := k
	for _, p := range path {
		switch cur.Kind() {
		case Object:
			next, ok := cur.Get(p)
			if !ok {
				return Keyed{}, false
			}
			cur = next
		case Array:
			i, ok := parsePathIndex(p)
			if !ok {
				return Keyed{}, false
			}
			if cur, ok = cur.Index(i); !ok {
				return Keyed{}, false
			}
		default:
			return Keyed{}, false
		}
	}
	return cur, true
}

// Exists is PostgreSQL's ? operator.
func (k Keyed) Exists(key []byte) bool {
	if k.Kind() == Object {
		_, ok := k.Get(key)
		return ok
	}
	return Value(k.B).Exists(key)
}

// AppendPlain appends k's self-contained form, with every key inline.
func (k Keyed) AppendPlain(dst []byte) []byte {
	switch k.Kind() {
	case Array:
		n := k.Len()
		start := len(dst)
		dst = append(dst, tagArray)
		dst = binary.AppendUvarint(dst, uint64(n))
		table := len(dst)
		dst = append(dst, make([]byte, 8*n)...)
		data := len(dst)
		for i := 0; i < n; i++ {
			e, _ := k.Index(i)
			dst = e.AppendPlain(dst)
			putOffset(dst[table+8*i:], 8, len(dst)-data)
		}
		return compactTable(dst, start, tagArray, table, data, n)
	case Object:
		n := k.Len()
		start := len(dst)
		dst = append(dst, tagObject)
		dst = binary.AppendUvarint(dst, uint64(n))
		table := len(dst)
		dst = append(dst, make([]byte, 16*n)...)
		data := len(dst)
		for i := 0; i < n; i++ {
			key, _, _ := k.Pair(i)
			dst = append(dst, key...)
			putOffset(dst[table+8*i:], 8, len(dst)-data)
		}
		keyBytes := len(dst) - data
		for i := 0; i < n; i++ {
			_, v, _ := k.Pair(i)
			dst = v.AppendPlain(dst)
			putOffset(dst[table+8*(n+i):], 8, len(dst)-data-keyBytes)
		}
		size := len(dst) - data
		code := widthCode(max(keyBytes, size-keyBytes))
		w := widthOf(code)
		dst[start] = tagObject | code
		for i := 0; i < 2*n; i++ {
			putOffset(dst[table+i*w:], w, readOffset(dst[table+8*i:], 8))
		}
		copy(dst[table+2*n*w:], dst[data:])
		return dst[:table+2*n*w+size]
	}
	return append(dst, k.B...)
}

// AppendText appends PostgreSQL's jsonb output text.
func (k Keyed) AppendText(dst []byte) []byte {
	switch k.Kind() {
	case Array:
		n := k.Len()
		dst = append(dst, '[')
		for i := 0; i < n; i++ {
			if i > 0 {
				dst = append(dst, ',', ' ')
			}
			e, _ := k.Index(i)
			dst = e.AppendText(dst)
		}
		return append(dst, ']')
	case Object:
		n := k.Len()
		dst = append(dst, '{')
		for i := 0; i < n; i++ {
			if i > 0 {
				dst = append(dst, ',', ' ')
			}
			key, v, ok := k.Pair(i)
			if !ok {
				break
			}
			dst = appendQuoted(dst, key)
			dst = append(dst, ':', ' ')
			dst = v.AppendText(dst)
		}
		return append(dst, '}')
	}
	return Value(k.B).AppendText(dst)
}

// AppendUnquoted is the ->> text.
func (k Keyed) AppendUnquoted(dst []byte) []byte {
	if s, ok := Value(k.B).Str(); ok {
		return append(dst, s...)
	}
	return k.AppendText(dst)
}

// ValidateKeyed is Validate for values whose objects may reference d.
func ValidateKeyed(b []byte, d *Dict) error {
	if !validKeyedValue(b, d, DefaultMaxDepth) {
		return errCorrupt
	}
	return nil
}

func validKeyedValue(b []byte, d *Dict, depth int) bool {
	if len(b) == 0 {
		return false
	}
	switch b[0] & 0xf0 {
	case tagKeyed:
		return validKeyedObject(b, d, depth)
	case tagArray:
		return validArrayWith(b, d, depth)
	case tagObject:
		// Inside a keyed value every object is keyed.
		return d == nil && validObjectWith(b, d, depth)
	}
	return validValue(b, depth)
}

func validKeyedObject(b []byte, d *Dict, depth int) bool {
	if depth <= 0 {
		return false
	}
	icode := b[0] >> 2 & 0x03
	if d == nil || icode > 2 {
		return false
	}
	n, c, ok := uvarint(b[1:])
	if !ok || n > uint64(len(b)) {
		return false
	}
	l, ok := Keyed{B: b, D: d}.layout()
	if !ok || l.ids != 1+c {
		return false
	}
	size := len(b) - l.data
	if widthCode(size) != b[0]&0x03 {
		return false
	}
	maxID, prevID, prev := 0, -1, 0
	for i := 0; i < l.n; i++ {
		id := readOffset(b[l.ids+i*l.iw:], l.iw)
		end := readOffset(b[l.table+i*l.w:], l.w)
		if id <= prevID || id >= d.Len() || end <= prev || end > size ||
			!validKeyedValue(b[l.data+prev:l.data+end], d, depth-1) {
			return false
		}
		maxID, prevID, prev = id, id, end
	}
	return prev == size && widthCode(maxID) == icode
}
