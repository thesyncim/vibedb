package tableaccess

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

const (
	swarLo64  = 0x0101010101010101
	swarHi64  = 0x8080808080808080
	swarQuote = swarLo64 * '"'
	swarBsl   = swarLo64 * '\\'
	litTrueU  = uint32('t') | uint32('r')<<8 | uint32('u')<<16 | uint32('e')<<24
	litNullU  = uint32('n') | uint32('u')<<8 | uint32('l')<<16 | uint32('l')<<24
	litFalsU  = uint32('f') | uint32('a')<<8 | uint32('l')<<16 | uint32('s')<<24
)

// jsonStop marks JSON value delimiters and whitespace.
var jsonStop = [256]bool{
	',': true, '}': true, ']': true,
	' ': true, '\n': true, '\t': true, '\r': true,
}

// skipKey scans from the opening quote of a JSON object key and returns the
// index of its closing quote. It reports ok=false on an escape or EOF.
// Kept compact so the compiler inlines it directly into topField/topFieldsInto.
func skipKey(b []byte, i int) (int, bool) {
	i++
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i, true
		}
		if c == '\\' {
			return 0, false
		}
		i++
	}
	return 0, false
}

// openJSONObj skips optional leading whitespace, consumes '{', and skips
// whitespace before the first member or closing '}'.
func openJSONObj(doc []byte) (int, bool) {
	n := len(doc)
	if n == 0 {
		return 0, false
	}
	i := 0
	if doc[0] != '{' {
		i = skipWS(doc, 0)
		if i >= n || doc[i] != '{' {
			return 0, false
		}
	}
	return skipWS(doc, i+1), true
}

// skipColonValue advances past ':', optional whitespace, and one JSON value.
func skipColonValue(doc []byte, i int) (start, end int, ok bool) {
	n := len(doc)
	if i < n && doc[i] <= ' ' {
		i = skipWS(doc, i)
	}
	if i >= n || doc[i] != ':' {
		return 0, 0, false
	}
	i++
	if i < n && doc[i] <= ' ' {
		i = skipWS(doc, i)
	}
	end = skipValue(doc, i)
	return i, end, end >= 0
}

// nextJSONMember advances past a member value's trailing whitespace and either
// reports the closing '}' (done=true) or consumes ',' and whitespace before the
// next key.
func nextJSONMember(doc []byte, i int) (next int, done, ok bool) {
	n := len(doc)
	if i < n && doc[i] <= ' ' {
		i = skipWS(doc, i)
	}
	if i >= n {
		return 0, false, false
	}
	if doc[i] == '}' {
		return i, true, true
	}
	if doc[i] != ',' {
		return 0, false, false
	}
	i++
	if i < n && doc[i] <= ' ' {
		i = skipWS(doc, i)
	}
	return i, false, true
}

// topField finds the last top-level member of doc named name and returns
// its value bytes. Stored documents were validated when written, so it
// scans structure without validating it again: one pass over the bytes,
// skipping keys inline, short strings in registers, long strings with
// SWAR/IndexByte, and containers by depth. It reports ok=false when doc is
// not an object it can scan this way (a key written with escapes, or
// malformed bytes); the caller then uses the validating path.
func topField(doc []byte, name string) (val []byte, found, ok bool) {
	i, objOK := openJSONObj(doc)
	if !objOK {
		return nil, false, false
	}
	n := len(doc)
	if i < n && doc[i] == '}' {
		return nil, false, true
	}
	nameLen := len(name)
	var nameFirst byte
	if nameLen != 0 {
		nameFirst = name[0]
	}
	for i < n {
		if doc[i] != '"' {
			return nil, false, false
		}
		j, keyOK := skipKey(doc, i)
		if !keyOK {
			return nil, false, false
		}
		keyStart := i + 1
		keyLen := j - keyStart
		start, end, valOK := skipColonValue(doc, j+1)
		if !valOK {
			return nil, false, false
		}
		if keyLen == nameLen && (nameLen == 0 || (doc[keyStart] == nameFirst && string(doc[keyStart:j]) == name)) {
			val, found = doc[start:end], true
		}
		var done bool
		if i, done, ok = nextJSONMember(doc, end); !ok {
			return nil, false, false
		}
		if done {
			return val, found, true
		}
	}
	return nil, false, false
}

// topFieldsInto finds the last top-level occurrence of every projected column
// in a single pass over doc. It reports ok=false when doc has an escaped key,
// is not an object, or is malformed; the caller then uses the validating path.
func (pf *projFast) topFieldsInto(doc []byte, starts, ends *[maxMultiProject]int) (present uint16, ok bool) {
	i, objOK := openJSONObj(doc)
	if !objOK {
		return 0, false
	}
	n := len(doc)
	if i < n && doc[i] == '}' {
		return 0, true
	}
	for i < n {
		if doc[i] != '"' {
			return 0, false
		}
		j, keyOK := skipKey(doc, i)
		if !keyOK {
			return 0, false
		}
		key := doc[i+1 : j]
		start, end, valOK := skipColonValue(doc, j+1)
		if !valOK {
			return 0, false
		}
		var mask uint16
		if len(key) == 0 {
			mask = pf.empty
		} else {
			mask = pf.first[key[0]]
		}
		for mask != 0 {
			k := bits.TrailingZeros16(mask)
			mask &= mask - 1
			if string(key) == pf.names[k] {
				starts[k] = start
				ends[k] = end
				present |= uint16(1) << uint(k)
			}
		}
		var done bool
		if i, done, ok = nextJSONMember(doc, end); !ok {
			return 0, false
		}
		if done {
			return present, true
		}
	}
	return 0, false
}

func skipWS(b []byte, i int) int {
	for i < len(b) && b[i] <= ' ' && (b[i] == ' ' || b[i] == '\n' || b[i] == '\t' || b[i] == '\r') {
		i++
	}
	return i
}

// skipString returns the index after the string whose opening quote is at i.
// Kept small so the short-string fast path stays inlineable.
func skipString(b []byte, i int) int {
	i++
	n := len(b)
	lim := i + 16
	if lim > n {
		lim = n
	}
	for i < lim {
		c := b[i]
		if c == '"' {
			return i + 1
		}
		if c == '\\' {
			if i+1 >= n {
				return -1
			}
			i += 2
			continue
		}
		i++
	}
	return skipStringLong(b, i)
}

func skipStringLong(b []byte, i int) int {
	n := len(b)
	start := i
	for i+8 <= n {
		w := binary.LittleEndian.Uint64(b[i:])
		xq := w ^ swarQuote
		xb := w ^ swarBsl
		m := ((xq - swarLo64) &^ xq & swarHi64) | ((xb - swarLo64) &^ xb & swarHi64)
		if m == 0 {
			i += 8
			if i-start >= 64 {
				break
			}
			continue
		}
		pos := i + bits.TrailingZeros64(m)>>3
		if b[pos] == '"' {
			return pos + 1
		}
		if pos+1 >= n {
			return -1
		}
		i = pos + 2
	}
	// Very long string: SIMD IndexByte.
	for i < n {
		j := bytes.IndexByte(b[i:], '"')
		if j < 0 {
			return -1
		}
		q := i + j
		k := q - 1
		for k >= 0 && b[k] == '\\' {
			k--
		}
		if (q-1-k)&1 == 0 {
			return q + 1
		}
		i = q + 1
	}
	return -1
}

// skipValue returns the index after the value starting at i, or -1.
func skipValue(b []byte, i int) int {
	n := len(b)
	if i >= n {
		return -1
	}
	c := b[i]
	if c == '"' {
		return skipString(b, i)
	}
	if c-'0' <= 9 || c == '-' {
		if c == '-' {
			i++
		}
		for i < n && b[i]-'0' <= 9 {
			i++
		}
		for i < n && !jsonStop[b[i]] {
			i++
		}
		return i
	}
	switch c {
	case 't':
		if i+4 <= n && binary.LittleEndian.Uint32(b[i:]) == litTrueU {
			return i + 4
		}
	case 'n':
		if i+4 <= n && binary.LittleEndian.Uint32(b[i:]) == litNullU {
			return i + 4
		}
	case 'f':
		if i+5 <= n && binary.LittleEndian.Uint32(b[i:]) == litFalsU && b[i+4] == 'e' {
			return i + 5
		}
	case '{', '[':
		depth := 0
		for i < n {
			switch b[i] {
			case '"':
				if i = skipString(b, i); i < 0 {
					return -1
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return -1
	}
	for i < n && !jsonStop[b[i]] {
		i++
	}
	return i
}
