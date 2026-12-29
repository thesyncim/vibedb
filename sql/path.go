package sql

import (
	"slices"
	"strconv"
	"strings"
)

// Rendering a parsed path to the spelling the engine's path compiler takes.

// AppendSpec appends the engine's path spelling for p to dst and returns the
// extended buffer. It allocates only if dst has to grow, so a caller lowering
// many paths reuses one buffer and allocates nothing.
func (p *PathExpr) AppendSpec(dst []byte) []byte {
	if p == nil || len(p.Segments) == 0 {
		return dst
	}
	if !needsPointer(p.Segments) {
		for i := range p.Segments {
			if i > 0 {
				dst = append(dst, '.')
			}
			dst = append(dst, p.Segments[i].Key...)
		}
		return dst
	}
	for i := range p.Segments {
		dst = append(dst, '/')
		if p.Segments[i].IsIndex {
			dst = strconv.AppendInt(dst, int64(p.Segments[i].Index), 10)
			continue
		}
		dst = appendPointerToken(dst, p.Segments[i].Key)
	}
	return dst
}

// Spec is AppendSpec into a fresh string, for diagnostics and tests. Lowering
// should use AppendSpec: this allocates once per call, which on a prepare path
// that renders a path per clause is exactly the allocation the arena exists to
// avoid.
func (p *PathExpr) Spec() string {
	if p == nil || len(p.Segments) == 0 {
		return ""
	}
	var buf [64]byte
	return string(p.AppendSpec(buf[:0]))
}

// AppendPointer appends p's RFC 6901 JSON Pointer spelling to dst, whether or
// not the dotted form would also have served.
func (p *PathExpr) AppendPointer(dst []byte) []byte {
	if p == nil {
		return dst
	}
	for i := range p.Segments {
		dst = append(dst, '/')
		if p.Segments[i].IsIndex {
			dst = strconv.AppendInt(dst, int64(p.Segments[i].Index), 10)
			continue
		}
		dst = appendPointerToken(dst, p.Segments[i].Key)
	}
	return dst
}

// IsPointer reports whether AppendPointer would write pointer.
func (p *PathExpr) IsPointer(pointer string) bool {
	if p == nil {
		return pointer == ""
	}
	next := func(c byte) bool {
		if pointer == "" || pointer[0] != c {
			return false
		}
		pointer = pointer[1:]
		return true
	}
	for i := range p.Segments {
		if !next('/') {
			return false
		}
		segment := &p.Segments[i]
		if segment.IsIndex {
			token, _, _ := strings.Cut(pointer, "/")
			if index, err := strconv.Atoi(token); err != nil || index != segment.Index {
				return false
			}
			pointer = pointer[len(token):]
			continue
		}
		for j := 0; j < len(segment.Key); j++ {
			ok := false
			switch c := segment.Key[j]; c {
			case '~':
				ok = next('~') && next('0')
			case '/':
				ok = next('~') && next('1')
			default:
				ok = next(c)
			}
			if !ok {
				return false
			}
		}
	}
	return pointer == ""
}

// needsPointer reports whether segs can only be spelled as a JSON Pointer.
func needsPointer(segs []Segment) bool {
	for i := range segs {
		if segs[i].IsIndex || segs[i].Key == "" ||
			segs[i].Key == "$key" ||
			strings.ContainsAny(segs[i].Key, "./~") {
			return true
		}
	}
	return false
}

// appendPointerToken appends key with RFC 6901's escapes applied: '~' becomes
// '~0' and '/' becomes '~1'.
func appendPointerToken(dst []byte, key string) []byte {
	if !strings.ContainsAny(key, "~/") {
		return append(dst, key...)
	}
	for i := 0; i < len(key); i++ {
		switch key[i] {
		case '~':
			dst = append(dst, '~', '0')
		case '/':
			dst = append(dst, '~', '1')
		default:
			dst = append(dst, key[i])
		}
	}
	return dst
}

// sameSpec reports whether two paths address the same value of the same range
// variable. It compares the parsed segments rather than the rendered specs so
// it needs no buffer, which matters because the GROUP BY, ORDER BY, and HAVING
// checks call it once per pair.
func (a *PathExpr) sameSpec(b *PathExpr) bool {
	return a == b || a != nil && b != nil && a.Source == b.Source && slices.Equal(a.Segments, b.Segments)
}
