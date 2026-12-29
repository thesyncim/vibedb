package tableaccess

import (
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibejson/x/byteview"
)

// AppendBinary appends the spec's wire form to dst, the form a shard request
// is to carry:
//
//	uvarint columns, then per column: uvarint length, name, purpose byte
//	uvarint terms, then per term: uvarint column, op byte, and for a
//	    comparison a kind byte followed by nothing (null), one byte (bool),
//	    or uvarint length and bytes (number spelling, decoded string)
//	uvarint projected+1 (0: whole documents), then uvarint column each
//
// A spec of one integer comparison and no projection is about a dozen bytes
// plus its column name.
func (p *Pushdown) AppendBinary(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(p.columns)))
	for _, c := range p.columns {
		dst = binary.AppendUvarint(dst, uint64(len(c.name)))
		dst = append(dst, c.name...)
		dst = append(dst, byte(c.purpose))
	}
	dst = binary.AppendUvarint(dst, uint64(len(p.terms)))
	for _, t := range p.terms {
		dst = binary.AppendUvarint(dst, uint64(t.col))
		dst = append(dst, byte(t.op))
		if t.op == OpIsNull || t.op == OpNotNull {
			continue
		}
		dst = append(dst, byte(t.kind))
		switch t.kind {
		case LitBool:
			if t.bval {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case LitNumber, LitString:
			dst = binary.AppendUvarint(dst, uint64(len(t.lit)))
			dst = append(dst, t.lit...)
		}
	}
	if p.project == nil {
		return binary.AppendUvarint(dst, 0)
	}
	dst = binary.AppendUvarint(dst, uint64(len(p.project))+1)
	for _, c := range p.project {
		dst = binary.AppendUvarint(dst, uint64(c))
	}
	return dst
}

// stackSlice returns a zero-length slice backed by buf when n fits, or a heap
// slice capped at maxCap otherwise.
func stackSlice[T any](buf *[8]T, n, maxCap int) []T {
	if n <= len(buf) {
		return buf[:0]
	}
	return make([]T, 0, min(n, maxCap))
}

// DecodePushdown compiles a spec from its wire form. It reports the bytes it
// consumed, so a request can carry the spec ahead of other fields.
func DecodePushdown(src []byte) (*Pushdown, int, error) {
	d := pushDecoder{src: src}
	ncols := d.count()
	if d.err != nil {
		return nil, 0, d.err
	}
	var colBuf [8]Column
	columns := stackSlice(&colBuf, ncols, len(src)/2)
	for i := 0; i < ncols && d.err == nil; i++ {
		// NewPushdownColumns copies every name into its own immutable slab.
		name := byteview.String(d.bytes())
		columns = append(columns, Column{Name: name, Purpose: Purpose(d.byte())})
	}
	nterms := d.count()
	if d.err != nil {
		return nil, 0, d.err
	}
	var termBuf [8]Term
	terms := stackSlice(&termBuf, nterms, len(src)/2)
	for i := 0; i < nterms && d.err == nil; i++ {
		t := Term{Column: d.count(), Op: Op(d.byte())}
		if t.Op != OpIsNull && t.Op != OpNotNull {
			t.Kind = LitKind(d.byte())
			switch t.Kind {
			case LitBool:
				b := d.byte()
				if b > 1 {
					d.fail()
				}
				if b == 1 {
					t.Lit = litTrueBytes
				} else {
					t.Lit = litFalseBytes
				}
			case LitNumber, LitString:
				t.Lit = d.bytes()
			}
		}
		terms = append(terms, t)
	}
	var projBuf [8]int
	var project []int
	if n := d.count(); n > 0 {
		project = stackSlice(&projBuf, n-1, len(src))
		for i := 0; i < n-1 && d.err == nil; i++ {
			project = append(project, d.count())
		}
	}
	if d.err != nil {
		return nil, 0, d.err
	}
	p, err := NewPushdownColumns(columns, terms, project)
	if err != nil {
		return nil, 0, err
	}
	return p, d.at, nil
}

type pushDecoder struct {
	src []byte
	at  int
	err error
}

func (d *pushDecoder) fail() {
	if d.err == nil {
		d.err = fmt.Errorf("%w: corrupt at byte %d", ErrPushdown, d.at)
	}
}

func (d *pushDecoder) count() int {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.src[d.at:])
	// A spec has one spelling: an overlong varint is corrupt, not equal.
	if n <= 0 || v > uint64(len(d.src)) || n > 1 && d.src[d.at+n-1] == 0 {
		d.fail()
		return 0
	}
	d.at += n
	return int(v)
}

func (d *pushDecoder) byte() byte {
	if d.err != nil || d.at >= len(d.src) {
		d.fail()
		return 0
	}
	b := d.src[d.at]
	d.at++
	return b
}

func (d *pushDecoder) bytes() []byte {
	n := d.count()
	if d.err != nil || n > len(d.src)-d.at {
		d.fail()
		return nil
	}
	b := d.src[d.at : d.at+n]
	d.at += n
	return b
}
