package jsonb

import (
	"bytes"
	"hash/maphash"
)

// kindRank is PostgreSQL's cross-type jsonb order:
// null < string < number < boolean < array < object.
func kindRank(k Kind) int {
	switch k {
	case Null:
		return 0
	case String:
		return 1
	case Number:
		return 2
	case Bool:
		return 3
	case Array:
		return 4
	case Object:
		return 5
	}
	return -1
}

func isScalarKind(k Kind) bool { return k != Array && k != Object }

// Compare orders a and b as PostgreSQL's jsonb btree operator class does.
// At top level a scalar sorts as a one-element array that loses to a real
// one, except that an empty top-level array sorts before every scalar.
func Compare(a, b Value) int {
	ka, kb := a.Kind(), b.Kind()
	sa, sb := isScalarKind(ka), isScalarKind(kb)
	switch {
	case sa && sb:
		return compareElem(a, b)
	case ka == Object || kb == Object:
		if ka != kb {
			if ka == Object {
				return 1
			}
			return -1
		}
		return compareObjects(a, b)
	case ka == Array && kb == Array:
		return compareArrays(a, b)
	case ka == Array: // b is a scalar
		if a.Len() == 0 {
			return -1
		}
		return 1
	default: // a scalar, b array
		if b.Len() == 0 {
			return 1
		}
		return -1
	}
}

// Equal reports Compare(a, b) == 0.
func Equal(a, b Value) bool {
	if bytes.Equal(a, b) {
		return true
	}
	return Compare(a, b) == 0
}

func compareElem(a, b Value) int {
	ka, kb := a.Kind(), b.Kind()
	if ka != kb {
		if kindRank(ka) < kindRank(kb) {
			return -1
		}
		return 1
	}
	switch ka {
	case Null:
		return 0
	case Bool:
		x, _ := a.Bool()
		y, _ := b.Bool()
		switch {
		case x == y:
			return 0
		case !x:
			return -1
		}
		return 1
	case Number:
		return compareNumbers(decodeNumber(a), decodeNumber(b))
	case String:
		x, _ := a.Str()
		y, _ := b.Str()
		return bytes.Compare(x, y)
	case Array:
		return compareArrays(a, b)
	case Object:
		return compareObjects(a, b)
	}
	return 0
}

func compareCount(x, y int) int {
	switch {
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

func compareArrays(a, b Value) int {
	n := a.Len()
	if c := compareCount(n, b.Len()); c != 0 {
		return c
	}
	for i := 0; i < n; i++ {
		x, _ := a.Index(i)
		y, _ := b.Index(i)
		if c := compareElem(x, y); c != 0 {
			return c
		}
	}
	return 0
}

func compareObjects(a, b Value) int {
	n := a.Len()
	if c := compareCount(n, b.Len()); c != 0 {
		return c
	}
	for i := 0; i < n; i++ {
		ka, va, _ := a.Pair(i)
		kb, vb, _ := b.Pair(i)
		if c := bytes.Compare(ka, kb); c != 0 {
			return c
		}
		if c := compareElem(va, vb); c != 0 {
			return c
		}
	}
	return 0
}

// scalarEqual is PostgreSQL's equalsJsonbScalarValue: same kind and value.
func scalarEqual(a, b Value) bool {
	ka := a.Kind()
	if ka != b.Kind() {
		return false
	}
	switch ka {
	case Null:
		return true
	case Bool:
		return a[0] == b[0]
	case String:
		x, _ := a.Str()
		y, _ := b.Str()
		return bytes.Equal(x, y)
	case Number:
		return compareNumbers(decodeNumber(a), decodeNumber(b)) == 0
	}
	return false
}

// Contains implements PostgreSQL's a @> b.
func Contains(a, b Value) bool {
	ka, kb := a.Kind(), b.Kind()
	if (ka == Object) != (kb == Object) {
		return false
	}
	if ka == Object {
		return containsObject(a, b)
	}
	// Both roots are arrays, a scalar root being a one-element raw array.
	if isScalarKind(ka) {
		if !isScalarKind(kb) {
			return false // a raw scalar never contains a real array
		}
		return scalarEqual(a, b)
	}
	if isScalarKind(kb) {
		return arrayHasScalar(a, b)
	}
	return containsArray(a, b)
}

func containsObject(a, b Value) bool {
	n := b.Len()
	if n > a.Len() {
		return false
	}
	for i := 0; i < n; i++ {
		k, bv, ok := b.Pair(i)
		if !ok {
			return false
		}
		av, ok := a.Get(k)
		if !ok {
			return false
		}
		if !containsValue(av, bv) {
			return false
		}
	}
	return true
}

// containsValue is the per-member rule: scalars must be equal, containers
// of the same kind must contain.
func containsValue(av, bv Value) bool {
	kb := bv.Kind()
	if isScalarKind(kb) {
		return scalarEqual(av, bv)
	}
	if av.Kind() != kb {
		return false
	}
	if kb == Object {
		return containsObject(av, bv)
	}
	return containsArray(av, bv)
}

func arrayHasScalar(a, s Value) bool {
	n := a.Len()
	for i := 0; i < n; i++ {
		e, _ := a.Index(i)
		if scalarEqual(e, s) {
			return true
		}
	}
	return false
}

func containsArray(a, b Value) bool {
	n := b.Len()
	m := a.Len()
	for i := 0; i < n; i++ {
		e, ok := b.Index(i)
		if !ok {
			return false
		}
		ke := e.Kind()
		if isScalarKind(ke) {
			if !arrayHasScalar(a, e) {
				return false
			}
			continue
		}
		found := false
		for j := 0; j < m && !found; j++ {
			x, _ := a.Index(j)
			if x.Kind() != ke {
				continue
			}
			if ke == Object {
				found = containsObject(x, e)
			} else {
				found = containsArray(x, e)
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// Hash writes a hash of v consistent with Equal into h: equal values,
// such as 1 and 1.0, hash alike.
func (v Value) Hash(h *maphash.Hash) {
	switch k := v.Kind(); k {
	case Null, Bool:
		h.WriteByte(v[0])
	case String:
		s, _ := v.Str()
		h.WriteByte(tagString)
		var lb [8]byte
		putOffset(lb[:], 8, len(s))
		h.Write(lb[:])
		h.Write(s)
	case Number:
		var buf [20]byte
		neg, point, src := decodeNumber(v).source(&buf)
		h.WriteByte(tagDecimal)
		if src.n == 0 {
			h.WriteByte(0)
			return
		}
		var hdr [10]byte
		hdr[0] = 1
		if neg {
			hdr[0] = 2
		}
		putOffset(hdr[1:], 8, point)
		h.Write(hdr[:9])
		for i := 0; i < src.n; i++ {
			h.WriteByte(src.at(i))
		}
		h.WriteByte(0xff)
	case Array:
		n := v.Len()
		h.WriteByte(tagArray)
		var lb [8]byte
		putOffset(lb[:], 8, n)
		h.Write(lb[:])
		for i := 0; i < n; i++ {
			e, _ := v.Index(i)
			e.Hash(h)
		}
	case Object:
		n := v.Len()
		h.WriteByte(tagObject)
		var lb [8]byte
		putOffset(lb[:], 8, n)
		h.Write(lb[:])
		for i := 0; i < n; i++ {
			key, val, _ := v.Pair(i)
			putOffset(lb[:], 8, len(key))
			h.Write(lb[:])
			h.Write(key)
			val.Hash(h)
		}
	}
}
