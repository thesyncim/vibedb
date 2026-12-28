package jsonb

import (
	"encoding/binary"
	"math"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	maxPooledEncoderElems = 4096
	maxPooledEncoderBytes = 64 << 10
)

var encoderPool = memlife.NewPool(nil, (*Encoder).resetForPool)

func (e *Encoder) resetForPool() bool {
	e.src = nil
	return cap(e.nodes) <= maxPooledEncoderElems &&
		cap(e.digits) <= maxPooledEncoderBytes &&
		cap(e.strs) <= maxPooledEncoderBytes &&
		cap(e.memb) <= maxPooledEncoderElems &&
		cap(e.perm) <= maxPooledEncoderElems &&
		cap(e.tmp) <= maxPooledEncoderElems
}

const (
	nNull uint8 = iota
	nFalse
	nTrue
	nNumber
	nString
	nArray
	nObject
)

// node is one parsed value. Containers are followed by their children in
// document order; an object's children alternate key and value.
type node struct {
	kind  uint8
	esc   bool  // string bytes live in Encoder.strs
	neg   bool  // number sign
	width uint8 // container offset width code
	off   int32 // string or digit span start; object: start in perm
	n     int32 // string or digit length; container: member count
	skip  int32 // index just past this subtree
	point int32 // number
	scale int32 // number
	size  int   // encoded size including the tag
	regA  int   // array: payload bytes; object: key bytes
	regB  int   // object: value bytes
}

// Encoder converts JSON text into the binary format. Its scratch space is
// reused across calls, so steady-state encoding allocates nothing beyond
// growing dst. An Encoder is not safe for concurrent use.
type Encoder struct {
	// MaxDepth bounds nesting (54001 beyond it); zero means
	// DefaultMaxDepth.
	MaxDepth int

	depth  int
	src    []byte
	nodes  []node
	digits []byte
	strs   []byte
	memb   []int32
	perm   []int32
	tmp    []int32
}

// Encode appends the binary form of the JSON text src to dst, applying
// PostgreSQL jsonb input rules: object keys sorted and deduplicated keeping
// the last, numbers as numeric (exact, with display scale), strings
// unescaped. Errors match PostgreSQL's input errors by class.
func (e *Encoder) Encode(dst, src []byte) ([]byte, error) {
	if len(src) > math.MaxInt32 {
		return dst, errSyntax
	}
	e.src = src
	e.nodes = e.nodes[:0]
	e.digits = e.digits[:0]
	e.strs = e.strs[:0]
	e.memb = e.memb[:0]
	e.perm = e.perm[:0]
	e.depth = 0
	i := skipSpace(src, 0)
	i, err := e.parseValue(i)
	if err != nil {
		e.src = nil
		return dst, err
	}
	if skipSpace(src, i) != len(src) {
		e.src = nil
		return dst, errSyntax
	}
	total := e.nodes[0].size
	if cap(dst)-len(dst) < total {
		grown := make([]byte, len(dst), len(dst)+total)
		copy(grown, dst)
		dst = grown
	}
	dst = e.write(dst, 0)
	e.src = nil
	return dst, nil
}

// Encode is a convenience wrapper using a pooled Encoder so repeated calls
// reuse scratch buffers instead of allocating per call.
func Encode(dst, src []byte) ([]byte, error) {
	e := encoderPool.Get()
	out, err := e.Encode(dst, src)
	encoderPool.Put(e)
	return out, err
}

func skipSpace(s []byte, i int) int {
	if i < len(s) && s[i] > ' ' {
		return i
	}
	if len(s)-i >= 16 {
		return skipSpaceLong(s, i)
	}
	return skipSpaceScalar(s, i)
}

func skipSpaceScalar(s []byte, i int) int {
	for i < len(s) {
		c := s[i]
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			return i
		}
		i++
	}
	return i
}

func scanStringPlainScalar(s []byte, i int) int {
	for i+8 <= len(s) {
		x := binary.LittleEndian.Uint64(s[i:])
		if specialBytes(x) != 0 {
			break
		}
		i += 8
	}
	for i < len(s) {
		c := s[i]
		if c == '"' || c == '\\' || c < 0x20 || c >= utf8.RuneSelf {
			return i
		}
		i++
	}
	return i
}

func (e *Encoder) parseValue(i int) (int, error) {
	if i >= len(e.src) {
		return i, errSyntax
	}
	switch c := e.src[i]; {
	case c == '{':
		return e.parseObject(i + 1)
	case c == '[':
		return e.parseArray(i + 1)
	case c == '"':
		_, end, err := e.parseString(i + 1)
		return end, err
	case c == 't':
		return e.literal(i, "true", nTrue, 1)
	case c == 'f':
		return e.literal(i, "false", nFalse, 1)
	case c == 'n':
		return e.literal(i, "null", nNull, 1)
	case c == '-' || (c >= '0' && c <= '9'):
		start := len(e.digits)
		end, d, buf, err := parseNumber(e.src, i, e.digits)
		e.digits = buf
		if err != nil {
			return end, err
		}
		// A number must end at a delimiter, as in "1x" being invalid.
		if end < len(e.src) && !isDelimiter(e.src[end]) {
			return end, errSyntax
		}
		nd := node{kind: nNumber, neg: d.neg, off: int32(start), n: int32(len(d.digits)),
			point: int32(d.point), scale: int32(d.scale), skip: int32(len(e.nodes) + 1)}
		nd.size = numberSize(d)
		e.nodes = append(e.nodes, nd)
		return end, nil
	}
	return i, errSyntax
}

func isDelimiter(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', ',', ']', '}', ':':
		return true
	}
	return false
}

func (e *Encoder) literal(i int, word string, kind uint8, size int) (int, error) {
	if len(e.src)-i < len(word) || string(e.src[i:i+len(word)]) != word {
		return i, errSyntax
	}
	end := i + len(word)
	if end < len(e.src) && !isDelimiter(e.src[end]) {
		return end, errSyntax
	}
	e.nodes = append(e.nodes, node{kind: kind, size: size, skip: int32(len(e.nodes) + 1)})
	return end, nil
}

func stringSize(n int) int {
	if n < 16 {
		return 1 + n
	}
	return 1 + uvarintLen(uint64(n)) + n
}

// parseString parses the string whose opening quote precedes i and appends
// its node. It returns the node index and the offset after the closing quote.
func (e *Encoder) parseString(i int) (int, int, error) {
	s := e.src
	start := i
	if len(s)-i >= 16 {
		i = scanStringPlainLong(s, i)
	} else {
		for i+8 <= len(s) {
			x := binary.LittleEndian.Uint64(s[i:])
			if specialBytes(x) != 0 {
				break
			}
			i += 8
		}
	}
	for i < len(s) {
		c := s[i]
		if c == '"' {
			idx := len(e.nodes)
			n := i - start
			e.nodes = append(e.nodes, node{kind: nString, off: int32(start), n: int32(n),
				size: stringSize(n), skip: int32(idx + 1)})
			return idx, i + 1, nil
		}
		if c == '\\' {
			return e.parseEscaped(start, i)
		}
		if c < 0x20 {
			return 0, i, errSyntax
		}
		if c < utf8.RuneSelf {
			i++
			continue
		}
		r, size := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && size <= 1 {
			return 0, i, errSyntax
		}
		i += size
	}
	return 0, i, errSyntax
}

// parseEscaped continues a string that has an escape at i, unescaping the
// whole string into e.strs.
func (e *Encoder) parseEscaped(start, i int) (int, int, error) {
	s := e.src
	base := len(e.strs)
	e.strs = append(e.strs, s[start:i]...)
	for i < len(s) {
		c := s[i]
		switch {
		case c == '"':
			idx := len(e.nodes)
			n := len(e.strs) - base
			e.nodes = append(e.nodes, node{kind: nString, esc: true, off: int32(base), n: int32(n),
				size: stringSize(n), skip: int32(idx + 1)})
			return idx, i + 1, nil
		case c == '\\':
			if i+1 >= len(s) {
				return 0, i, errSyntax
			}
			switch s[i+1] {
			case '"', '\\', '/':
				e.strs = append(e.strs, s[i+1])
			case 'b':
				e.strs = append(e.strs, '\b')
			case 'f':
				e.strs = append(e.strs, '\f')
			case 'n':
				e.strs = append(e.strs, '\n')
			case 'r':
				e.strs = append(e.strs, '\r')
			case 't':
				e.strs = append(e.strs, '\t')
			case 'u':
				r, ok := hex4(s, i+2)
				if !ok {
					return 0, i, errSyntax
				}
				i += 6
				switch {
				case r == 0:
					return 0, i, errNUL
				case r >= 0xd800 && r <= 0xdbff:
					if i+1 >= len(s) || s[i] != '\\' || s[i+1] != 'u' {
						return 0, i, errSurrogate
					}
					lo, ok := hex4(s, i+2)
					if !ok {
						return 0, i, errSyntax
					}
					if lo < 0xdc00 || lo > 0xdfff {
						return 0, i, errSurrogate
					}
					i += 6
					r = 0x10000 + (r-0xd800)<<10 + (lo - 0xdc00)
				case r >= 0xdc00 && r <= 0xdfff:
					return 0, i, errSurrogate
				}
				e.strs = utf8.AppendRune(e.strs, r)
				continue
			default:
				return 0, i, errSyntax
			}
			i += 2
		case c < 0x20:
			return 0, i, errSyntax
		case c < utf8.RuneSelf:
			e.strs = append(e.strs, c)
			i++
		default:
			r, size := utf8.DecodeRune(s[i:])
			if r == utf8.RuneError && size <= 1 {
				return 0, i, errSyntax
			}
			e.strs = append(e.strs, s[i:i+size]...)
			i += size
		}
	}
	return 0, i, errSyntax
}

const (
	lsb = 0x0101010101010101
	msb = 0x8080808080808080
)

// specialBytes is nonzero when any byte of x is '"', '\\', below 0x20 or
// at least 0x80.
func specialBytes(x uint64) uint64 {
	q := x ^ (lsb * '"')
	b := x ^ (lsb * '\\')
	return ((q-lsb)&^q | (b-lsb)&^b | (x-lsb*0x20)&^x | x) & msb
}

func hex4(s []byte, i int) (rune, bool) {
	if i+4 > len(s) {
		return 0, false
	}
	var r rune
	for _, c := range s[i : i+4] {
		switch {
		case c >= '0' && c <= '9':
			r = r<<4 | rune(c-'0')
		case c >= 'a' && c <= 'f':
			r = r<<4 | rune(c-'a'+10)
		case c >= 'A' && c <= 'F':
			r = r<<4 | rune(c-'A'+10)
		default:
			return 0, false
		}
	}
	return r, true
}

func (e *Encoder) enter() error {
	e.depth++
	limit := e.MaxDepth
	if limit <= 0 {
		limit = DefaultMaxDepth
	}
	if e.depth > limit {
		return errDepth
	}
	return nil
}

func (e *Encoder) parseArray(i int) (int, error) {
	if err := e.enter(); err != nil {
		return i, err
	}
	idx := len(e.nodes)
	e.nodes = append(e.nodes, node{kind: nArray})
	i = skipSpace(e.src, i)
	count, payload := 0, 0
	if i < len(e.src) && e.src[i] == ']' {
		i++
	} else {
		for {
			child := len(e.nodes)
			var err error
			i, err = e.parseValue(i)
			if err != nil {
				e.depth--
				return i, err
			}
			payload += e.nodes[child].size
			count++
			i = skipSpace(e.src, i)
			if i >= len(e.src) {
				e.depth--
				return i, errSyntax
			}
			if e.src[i] == ',' {
				i = skipSpace(e.src, i+1)
				continue
			}
			if e.src[i] == ']' {
				i++
				break
			}
			e.depth--
			return i, errSyntax
		}
	}
	e.depth--
	w := widthCode(payload)
	nd := &e.nodes[idx]
	nd.n = int32(count)
	nd.width = w
	nd.regA = payload
	nd.skip = int32(len(e.nodes))
	nd.size = 1 + uvarintLen(uint64(count)) + count*widthOf(w) + payload
	return i, nil
}

func (e *Encoder) key(k int32) []byte {
	nd := &e.nodes[k]
	if nd.esc {
		return e.strs[nd.off : nd.off+nd.n]
	}
	return e.src[nd.off : nd.off+nd.n]
}

func (e *Encoder) parseObject(i int) (int, error) {
	if err := e.enter(); err != nil {
		return i, err
	}
	idx := len(e.nodes)
	e.nodes = append(e.nodes, node{kind: nObject})
	base := len(e.memb)
	i = skipSpace(e.src, i)
	if i < len(e.src) && e.src[i] == '}' {
		i++
	} else {
		for {
			if i >= len(e.src) || e.src[i] != '"' {
				e.depth--
				return i, errSyntax
			}
			k, end, err := e.parseString(i + 1)
			if err != nil {
				e.depth--
				return end, err
			}
			e.memb = append(e.memb, int32(k))
			i = skipSpace(e.src, end)
			if i >= len(e.src) || e.src[i] != ':' {
				e.depth--
				return i, errSyntax
			}
			i = skipSpace(e.src, i+1)
			if i, err = e.parseValue(i); err != nil {
				e.depth--
				return i, err
			}
			i = skipSpace(e.src, i)
			if i >= len(e.src) {
				e.depth--
				return i, errSyntax
			}
			if e.src[i] == ',' {
				i = skipSpace(e.src, i+1)
				continue
			}
			if e.src[i] == '}' {
				i++
				break
			}
			e.depth--
			return i, errSyntax
		}
	}
	e.depth--
	members := e.sortMembers(e.memb[base:])
	permOff := len(e.perm)
	keys, vals := 0, 0
	for _, k := range members {
		keys += int(e.nodes[k].n)
		vals += e.nodes[k+1].size
	}
	e.perm = append(e.perm, members...)
	e.memb = e.memb[:base]
	count := len(members)
	w := widthCode(max(keys, vals))
	nd := &e.nodes[idx]
	nd.n = int32(count)
	nd.off = int32(permOff)
	nd.width = w
	nd.regA = keys
	nd.regB = vals
	nd.skip = int32(len(e.nodes))
	nd.size = 1 + uvarintLen(uint64(count)) + 2*count*widthOf(w) + keys + vals
	return i, nil
}

// sortMembers orders key node indices by PostgreSQL key order, stable, and
// drops all but the last of each duplicate key. It reuses m's storage.
func (e *Encoder) sortMembers(m []int32) []int32 {
	if len(m) <= 1 {
		return m
	}
	sorted := true
	prev := e.key(m[0])
	for j := 1; j < len(m); j++ {
		cur := e.key(m[j])
		if keyCompareBytes(prev, cur) >= 0 {
			sorted = false
			break
		}
		prev = cur
	}
	if sorted {
		return m
	}
	if len(m) <= 24 {
		for j := 1; j < len(m); j++ {
			v := m[j]
			kv := e.key(v)
			h := j
			for h > 0 && keyCompareBytes(e.key(m[h-1]), kv) > 0 {
				m[h] = m[h-1]
				h--
			}
			m[h] = v
		}
	} else {
		e.mergeSort(m)
	}
	out := m[:0]
	for j := 0; j < len(m); j++ {
		if j+1 < len(m) && keyCompareBytes(e.key(m[j]), e.key(m[j+1])) == 0 {
			continue
		}
		out = append(out, m[j])
	}
	return out
}

// mergeSort is a stable bottom-up merge sort over key node indices.
func (e *Encoder) mergeSort(m []int32) {
	n := len(m)
	if cap(e.tmp) < n {
		e.tmp = make([]int32, n)
	}
	src, dst := m, e.tmp[:n]
	for width := 1; width < n; width *= 2 {
		for lo := 0; lo < n; lo += 2 * width {
			mid := min(lo+width, n)
			hi := min(lo+2*width, n)
			a, b, k := lo, mid, lo
			for a < mid && b < hi {
				if keyCompareBytes(e.key(src[b]), e.key(src[a])) < 0 {
					dst[k] = src[b]
					b++
				} else {
					dst[k] = src[a]
					a++
				}
				k++
			}
			k += copy(dst[k:], src[a:mid])
			copy(dst[k:], src[b:hi])
		}
		src, dst = dst, src
	}
	if &src[0] != &m[0] {
		copy(m, src)
	}
}

func (e *Encoder) write(dst []byte, idx int32) []byte {
	nd := &e.nodes[idx]
	switch nd.kind {
	case nNull:
		return append(dst, tagNull)
	case nFalse:
		return append(dst, tagFalse)
	case nTrue:
		return append(dst, tagTrue)
	case nNumber:
		d := decimal{neg: nd.neg, point: int(nd.point), scale: int(nd.scale), digits: e.digits[nd.off : nd.off+nd.n]}
		return appendNumber(dst, d)
	case nString:
		return appendString(dst, e.key(idx))
	case nArray:
		w := widthOf(nd.width)
		dst = append(dst, tagArray|nd.width)
		dst = binary.AppendUvarint(dst, uint64(nd.n))
		table := len(dst)
		dst = dst[:table+int(nd.n)*w]
		end := 0
		for c, k := idx+1, 0; c < nd.skip; c, k = e.nodes[c].skip, k+1 {
			end += e.nodes[c].size
			putOffset(dst[table+k*w:], w, end)
		}
		for c := idx + 1; c < nd.skip; c = e.nodes[c].skip {
			dst = e.write(dst, c)
		}
		return dst
	}
	// Object.
	w := widthOf(nd.width)
	n := int(nd.n)
	members := e.perm[nd.off : int(nd.off)+n]
	dst = append(dst, tagObject|nd.width)
	dst = binary.AppendUvarint(dst, uint64(n))
	table := len(dst)
	dst = dst[:table+2*n*w]
	kend, vend := 0, 0
	for j, k := range members {
		kend += int(e.nodes[k].n)
		vend += e.nodes[k+1].size
		putOffset(dst[table+j*w:], w, kend)
		putOffset(dst[table+(n+j)*w:], w, vend)
	}
	for _, k := range members {
		dst = append(dst, e.key(k)...)
	}
	for _, k := range members {
		dst = e.write(dst, k+1)
	}
	return dst
}

func appendString(dst, s []byte) []byte {
	if len(s) < 16 {
		dst = append(dst, tagShortStr|byte(len(s)))
	} else {
		dst = append(dst, tagString)
		dst = binary.AppendUvarint(dst, uint64(len(s)))
	}
	return append(dst, s...)
}
