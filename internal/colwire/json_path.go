package colwire

import (
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// JSONPath is an object-member path compiled against one column of a
// Batch. On a SHAPED JSON vector it is resolved once per shape against the
// skeletons, so Append answers a row from the leaf sub-columns in O(1)
// without touching the reconstructed document (the basis for predicate and
// projection pushdown). Other vectors fall back to a validating scan of the
// document. Duplicate keys resolve to the last occurrence, like
// PostgreSQL jsonb and vibejson.GetRaw. A JSONPath is reusable; it is valid until the
// batch's Workspace parses another batch.
type JSONPath struct {
	b      *Batch
	col    int
	v      *vec
	tag    int // MIXED: index of the JSON child, else -1
	keys   []string
	ptr    []byte
	keyOff []int
	hits   []pathHit
}

const (
	hitMissing  uint8 = iota
	hitSegment        // skeleton span [a,b) holding markers from m0
	hitDescend        // inside raw leaf m0, pointer from keys[ki:]
	hitFallback       // scan the reconstructed document
)

type pathHit struct {
	kind   uint8
	a, b   int32
	m0, ki int32
}

// CompileJSONPath resolves keys (retained, not copied) for column col.
func (b *Batch) CompileJSONPath(col int, keys []string, p *JSONPath) {
	p.b, p.col, p.keys, p.v, p.tag = b, col, keys, nil, -1
	p.ptr, p.keyOff = p.ptr[:0], p.keyOff[:0]
	for _, k := range keys {
		p.keyOff = append(p.keyOff, len(p.ptr))
		p.ptr = append(p.ptr, '/')
		for i := 0; i < len(k); i++ {
			switch k[i] {
			case '~':
				p.ptr = append(p.ptr, '~', '0')
			case '/':
				p.ptr = append(p.ptr, '~', '1')
			default:
				p.ptr = append(p.ptr, k[i])
			}
		}
	}
	p.keyOff = append(p.keyOff, len(p.ptr))
	c := &b.cols[col]
	if c.allNull {
		return
	}
	for i := 0; i < c.nchild; i++ {
		if c.child[i].kind == kindJSON {
			p.v = &c.child[i]
			if c.nchild > 1 {
				p.tag = i
			}
		}
	}
	p.hits = p.hits[:0]
	if p.v == nil || p.v.shaped == nil {
		return
	}
	for s := range p.v.shaped.shapes {
		p.hits = append(p.hits, resolveSkel(p.v.shaped.shapes[s].skel, keys))
	}
}

// Append appends the exact JSON spelling of the value at the path in row
// and reports whether it exists.
func (p *JSONPath) Append(row int, dst []byte) ([]byte, bool) {
	if p.v == nil {
		return dst, false
	}
	c := &p.b.cols[p.col]
	if c.isNull(row) {
		return dst, false
	}
	j := c.dense(row)
	if p.tag >= 0 {
		if int(c.tags[j]) != p.tag {
			return dst, false
		}
		j = int(c.idx[j])
	}
	v := p.v
	sc := v.shaped
	if sc == nil {
		return p.scan(dst, docBytes(v, j), 0)
	}
	s := sc.ids[j]
	h := &p.hits[s]
	rank := int(sc.rank[j])
	sh := &sc.shapes[s]
	switch h.kind {
	case hitSegment:
		m := int(sh.leaf0) + int(h.m0)
		for _, ch := range sh.skel[h.a:h.b] {
			if ch == markScalar || ch == markList {
				dst = sc.leaves[m].appendMarker(dst, rank)
				m++
			} else {
				dst = append(dst, ch)
			}
		}
		return dst, true
	case hitDescend:
		l := &sc.leaves[int(sh.leaf0)+int(h.m0)]
		kind, i := l.types[0], rank
		if l.k > 1 {
			kind, i = l.types[l.tags[rank]], int(l.tidx[rank])
		}
		if kind != leafRaw {
			return dst, false
		}
		return p.scan(dst, l.raw.bytes(i), int(h.ki))
	case hitFallback:
		p.b.materialize()
		return p.scan(dst, v.data[v.offs[j]:v.offs[j+1]], 0)
	}
	return dst, false
}

func (p *JSONPath) scan(dst, doc []byte, ki int) ([]byte, bool) {
	val, ok, err := vibejson.GetRaw(doc, byteview.String(p.ptr[p.keyOff[ki]:]))
	if err != nil || !ok {
		return dst, false
	}
	return append(dst, val.Bytes()...), true
}

func docBytes(v *vec, j int) []byte {
	switch v.mode {
	case modeConst:
		return v.cst.Payload()
	case modeDict:
		return v.dict[v.codes[j]].Payload()
	case modeCells:
		return v.cells[j].Payload()
	}
	return v.data[v.offs[j]:v.offs[j+1]]
}

// skelCursor walks a skeleton: JSON text whose leaf values are marker
// bytes. Any byte sequence the walker does not understand makes the caller
// fall back to scanning documents, so a malformed skeleton is harmless.
type skelCursor struct {
	s   []byte
	i   int
	m   int // markers passed
	bad bool
}

func (c *skelCursor) space() {
	for c.i < len(c.s) {
		switch c.s[c.i] {
		case ' ', '\t', '\n', '\r':
			c.i++
		default:
			return
		}
	}
}

// str skips a string at c.i and returns its inner bytes and whether it
// holds an escape.
func (c *skelCursor) str() ([]byte, bool) {
	if c.i >= len(c.s) || c.s[c.i] != '"' {
		c.bad = true
		return nil, false
	}
	start := c.i + 1
	esc := false
	for k := start; k < len(c.s); k++ {
		switch c.s[k] {
		case '\\':
			esc = true
			k++
		case '"':
			c.i = k + 1
			return c.s[start:k], esc
		case markScalar, markList:
			c.bad = true
			return nil, false
		}
	}
	c.bad = true
	return nil, false
}

func (c *skelCursor) skipValue(depth int) {
	c.space()
	if c.i >= len(c.s) || depth > 64 {
		c.bad = true
		return
	}
	switch c.s[c.i] {
	case markScalar, markList:
		c.i++
		c.m++
	case '"':
		c.str()
	case '{', '[':
		closeB := byte('}')
		if c.s[c.i] == '[' {
			closeB = ']'
		}
		obj := closeB == '}'
		c.i++
		c.space()
		if c.i < len(c.s) && c.s[c.i] == closeB {
			c.i++
			return
		}
		for !c.bad {
			if obj {
				c.space()
				c.str()
				c.space()
				if c.bad || c.i >= len(c.s) || c.s[c.i] != ':' {
					c.bad = true
					return
				}
				c.i++
			}
			c.skipValue(depth + 1)
			c.space()
			if c.bad || c.i >= len(c.s) {
				c.bad = true
				return
			}
			if c.s[c.i] == closeB {
				c.i++
				return
			}
			if c.s[c.i] != ',' {
				c.bad = true
				return
			}
			c.i++
		}
	default:
		for c.i < len(c.s) {
			switch c.s[c.i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r', markScalar, markList:
				return
			}
			c.i++
		}
	}
}

func resolveSkel(skel []byte, keys []string) pathHit {
	c := skelCursor{s: skel}
	for ki, key := range keys {
		c.space()
		if c.i >= len(c.s) {
			return pathHit{kind: hitFallback}
		}
		switch c.s[c.i] {
		case markScalar:
			return pathHit{kind: hitDescend, m0: int32(c.m), ki: int32(ki)}
		case '{':
		default:
			return pathHit{kind: hitMissing}
		}
		c.i++
		// The last duplicate wins, like PostgreSQL jsonb and vibejson.GetRaw.
		at, atM := -1, 0
		for {
			c.space()
			if c.i < len(c.s) && c.s[c.i] == '}' && at < 0 {
				return pathHit{kind: hitMissing}
			}
			k, esc := c.str()
			if esc {
				return pathHit{kind: hitFallback}
			}
			c.space()
			if c.bad || c.i >= len(c.s) || c.s[c.i] != ':' {
				return pathHit{kind: hitFallback}
			}
			c.i++
			if string(k) == key {
				c.space()
				at, atM = c.i, c.m
			}
			c.skipValue(0)
			c.space()
			if c.bad || c.i >= len(c.s) {
				return pathHit{kind: hitFallback}
			}
			if c.s[c.i] == ',' {
				c.i++
				continue
			}
			if c.s[c.i] != '}' {
				return pathHit{kind: hitFallback}
			}
			if at < 0 {
				return pathHit{kind: hitMissing}
			}
			c.i, c.m = at, atM
			break
		}
	}
	c.space()
	a, m0 := c.i, c.m
	c.skipValue(0)
	if c.bad {
		return pathHit{kind: hitFallback}
	}
	return pathHit{kind: hitSegment, a: int32(a), b: int32(c.i), m0: int32(m0)}
}
