package colwire

import (
	"strconv"
	"unsafe"
)

// Document reconstruction for SHAPED JSON vectors. This is the decode hot
// loop, so stores go through unchecked word writes: every row first ensures
// the arena holds the shape's worst-case document plus 16 bytes, which
// bounds every store below (each writes at most 16 bytes past the current
// end, and the current end never passes the ensured bound). Loads come from
// slices that carry 16 readable bytes past each value: skeleton literals,
// token slots, and dictionary copies are padded, and direct string data is
// only word-loaded while 16 bytes remain in its base slice.

func ld64(b unsafe.Pointer, i int) uint64    { return *(*uint64)(unsafe.Add(b, i)) }
func st64(b unsafe.Pointer, i int, w uint64) { *(*uint64)(unsafe.Add(b, i)) = w }

// copy16 copies 16 bytes from src+i to dst+p.
func copy16(dst unsafe.Pointer, p int, src unsafe.Pointer, i int) {
	st64(dst, p, ld64(src, i))
	st64(dst, p+8, ld64(src, i+8))
}

const tokMaxRange = 2048

// prepFast picks l's render path and builds a token table when every value
// can be pre-rendered into a 15-byte slot: dictionary and constant strings,
// null/false/true, and integers of a small range relative to the count.
func (l *dleaf) prepFast() {
	l.tok, l.tokIdx, l.tokBase = l.tok[:0], nil, 0
	if l.n == 0 {
		l.fk = opEnd
		return
	}
	if l.k > 1 {
		l.fk = opMulti
		return
	}
	l.fk = opLit + l.types[0]
	switch l.types[0] {
	case leafLit:
		for c := range litWords {
			l.addTok(litWords[c], 0, litLens[c])
		}
		l.fk, l.tokIdx = opTok, l.lit
	case leafStr:
		b := &l.str
		if b.codes == nil && !b.cnst {
			return
		}
		nd := len(b.offs) - 1
		for i := 0; i < nd; i++ {
			if b.offs[i+1]-b.offs[i] > 13 {
				l.tok = l.tok[:0]
				return
			}
			var slot [16]byte
			s := b.base[b.offs[i]:b.offs[i+1]]
			slot[0] = '"'
			copy(slot[1:], s)
			slot[1+len(s)] = '"'
			l.tok = append(l.tok, slot[:15]...)
			l.tok = append(l.tok, byte(len(s)+2))
		}
		if b.cnst {
			l.fk = opTokConst
			return
		}
		l.fk, l.tokIdx = opTok, b.codes
	case leafInt:
		v := l.ints
		mn, mx := v[0], v[0]
		for _, x := range v[1:] {
			mn, mx = min(mn, x), max(mx, x)
		}
		if mx-mn < 0 || mx-mn >= tokMaxRange || int(mx-mn) > len(v)/2 {
			return
		}
		var slot [32]byte
		for x := mn; x <= mx; x++ {
			n := putInt(slot[:], 0, x)
			if n > 15 {
				l.tok = l.tok[:0]
				return
			}
			slot[15] = byte(n)
			l.tok = append(l.tok, slot[:16]...)
		}
		l.fk, l.tokIdx, l.tokBase = opTok, v, mn
	}
}

func (l *dleaf) addTok(w0, w1 uint64, n int) {
	var slot [16]byte
	for i := 0; i < 8; i++ {
		slot[i] = byte(w0 >> (8 * i))
		slot[8+i] = byte(w1 >> (8 * i))
	}
	slot[15] = byte(n)
	l.tok = append(l.tok, slot[:]...)
}

// putTok writes token slot j of tok at p.
func putTok(ob unsafe.Pointer, p int, tok []byte, j int) int {
	t := tok[j*16 : j*16+16]
	tb := unsafe.Pointer(unsafe.SliceData(t))
	w1 := ld64(tb, 8)
	st64(ob, p, ld64(tb, 0))
	st64(ob, p+8, w1)
	return p + int(w1>>56)
}

// putBytesU writes value j of b at p.
func putBytesU(ob unsafe.Pointer, p int, b *dbytes, j int) int {
	i := b.idx(j)
	o0, o1 := int(b.offs[i]), int(b.offs[i+1])
	if l := o1 - o0; l <= 16 && o0+16 <= len(b.base) {
		copy16(ob, p, unsafe.Pointer(unsafe.SliceData(b.base)), o0)
	} else if l <= 32 && o0+32 <= len(b.base) {
		// l > 16, so 32 bytes stay within the value plus 16 of slack.
		src := unsafe.Pointer(unsafe.SliceData(b.base))
		copy16(ob, p, src, o0)
		copy16(ob, p+16, src, o0+16)
	} else {
		copy(unsafe.Slice((*byte)(unsafe.Add(ob, p)), o1-o0), b.base[o0:o1])
	}
	return p + o1 - o0
}

func st32(b unsafe.Pointer, i int, w uint32) { *(*uint32)(unsafe.Add(b, i)) = w }

// dig3[i] holds i as three zero-padded ASCII digits in bytes 0-2 and its
// unpadded digit count in byte 3.
var dig3 = func() (t [1000]uint32) {
	for i := range t {
		n := 1
		if i >= 100 {
			n = 3
		} else if i >= 10 {
			n = 2
		}
		t[i] = uint32('0'+i/100) | uint32('0'+i/10%10)<<8 | uint32('0'+i%10)<<16 | uint32(n)<<24
	}
	return
}()

// putHead3 writes u < 1000 without leading zeros.
func putHead3(ob unsafe.Pointer, p int, u uint64) int {
	w := dig3[u]
	n := int(w >> 24)
	st32(ob, p, w>>(8*uint(3-n)))
	return p + n
}

// putUintU writes u in decimal at p (needs 20 bytes + 8 of slack).
func putUintU(ob unsafe.Pointer, p int, u uint64) int {
	if u < 1000 {
		return putHead3(ob, p, u)
	}
	if u < 1e6 {
		hi, lo := u/1000, u%1000
		p = putHead3(ob, p, hi)
		st32(ob, p, dig3[lo])
		return p + 3
	}
	if u < 1e9 {
		hi, mid, lo := u/1e6, u/1000%1000, u%1000
		p = putHead3(ob, p, hi)
		st32(ob, p, dig3[mid])
		st32(ob, p+3, dig3[lo])
		return p + 6
	}
	if u < 1e8 {
		d := decimalDigits(u)
		st64(ob, p, swarDigits8(u)>>(8*uint(8-d)))
		return p + d
	}
	if u < 1e16 {
		hi, lo := u/1e8, u%1e8
		d := decimalDigits(hi)
		st64(ob, p, swarDigits8(hi)>>(8*uint(8-d)))
		st64(ob, p+d, swarDigits8(lo))
		return p + d + 8
	}
	var tmp [24]byte
	b := strconv.AppendUint(tmp[:0], u, 10)
	copy(unsafe.Slice((*byte)(unsafe.Add(ob, p)), len(b)), b)
	return p + len(b)
}

func putIntU(ob unsafe.Pointer, p int, x int64) int {
	u := uint64(x)
	if x < 0 {
		*(*byte)(unsafe.Add(ob, p)) = '-'
		p++
		u = -u
	}
	return putUintU(ob, p, u)
}

// renderU writes value i of l (a non-list leaf) at p.
func (l *dleaf) renderU(ob unsafe.Pointer, p, i int) int {
	switch l.fk {
	case opTok:
		return putTok(ob, p, l.tok, int(l.tokIdx[i]-l.tokBase))
	case opTokConst:
		return putTok(ob, p, l.tok, 0)
	case opMulti:
		return l.renderKindU(ob, p, l.types[l.tags[i]], int(l.tidx[i]))
	}
	return l.renderKindU(ob, p, l.types[0], i)
}

// putList writes elements [i0, i1) of el comma-separated at p; the caller
// ensured room for all of them. Each element is followed by a comma that the
// next skeleton literal overwrites.
func (el *dleaf) putList(ob unsafe.Pointer, p, i0, i1 int) int {
	if i0 == i1 {
		return p
	}
	switch el.fk {
	case opTok:
		idx, base, tok := el.tokIdx[i0:i1], el.tokBase, el.tok
		for _, x := range idx {
			p = putTok(ob, p, tok, int(x-base))
			*(*byte)(unsafe.Add(ob, p)) = ','
			p++
		}
	case opInt:
		for _, x := range el.ints[i0:i1] {
			p = putIntU(ob, p, x)
			*(*byte)(unsafe.Add(ob, p)) = ','
			p++
		}
	default:
		for i := i0; i < i1; i++ {
			p = el.renderU(ob, p, i)
			*(*byte)(unsafe.Add(ob, p)) = ','
			p++
		}
	}
	return p - 1
}

// renderKindU writes value i of the kind sub-vector at p.
func (l *dleaf) renderKindU(ob unsafe.Pointer, p int, kind uint8, i int) int {
	switch kind {
	case leafInt:
		return putIntU(ob, p, l.ints[i])
	case leafStr:
		*(*byte)(unsafe.Add(ob, p)) = '"'
		p = putBytesU(ob, p+1, &l.str, i)
		*(*byte)(unsafe.Add(ob, p)) = '"'
		return p + 1
	case leafDec:
		return putDecU(ob, p, l.decI[i], l.decF[i], int(l.decS[i]))
	case leafRaw:
		return putBytesU(ob, p, &l.raw, i)
	}
	c := l.lit[i]
	st64(ob, p, litWords[c])
	return p + litLens[c]
}

// putDecU is putDec with unchecked stores.
func putDecU(ob unsafe.Pointer, p int, ip, fp int64, s int) int {
	u, f := uint64(ip), uint64(fp)
	if ip < 0 || fp < 0 {
		*(*byte)(unsafe.Add(ob, p)) = '-'
		p++
	}
	if ip < 0 {
		u = -u
	}
	if fp < 0 {
		f = -f
	}
	p = putUintU(ob, p, u)
	*(*byte)(unsafe.Add(ob, p)) = '.'
	p++
	if s <= 8 {
		st64(ob, p, swarDigits8(f)>>(8*uint(8-s)))
		return p + s
	}
	st64(ob, p+s-8, swarDigits8(f%1e8))
	f /= 1e8
	for k := s - 9; k >= 0; k-- {
		*(*byte)(unsafe.Add(ob, p+k)) = byte('0' + f%10)
		f /= 10
	}
	return p + s
}

// reconstruct writes every document into v's arena. It is renderDoc
// inlined into the row loop (the call costs ~20% on small documents).
func (sc *shapedCol) reconstruct(v *vec, n, lim, est int) error {
	out := v.bufArena[:cap(v.bufArena)]
	if len(out) < 64 {
		out = make([]byte, min(est, lim)+64)
	}
	offs := growU32(&v.bufO, n+1)
	shapes, rank := sc.shapes, sc.rank
	lb := unsafe.Pointer(unsafe.SliceData(sc.lits))
	ob := unsafe.Pointer(unsafe.SliceData(out))
	p := 0
	var err error
	for r, s := range sc.ids {
		offs[r] = uint32(p)
		sh := &shapes[s]
		if p+sh.need > len(out) {
			if out, err = growJSON(out, p, sh.need, lim); err != nil {
				v.bufArena = out
				return err
			}
			ob = unsafe.Pointer(unsafe.SliceData(out))
		}
		ri := int(rank[r])
		ops := sc.ops[sh.op0 : sh.op0+sh.nop]
		for k := range ops {
			op := &ops[k]
			if op.ln <= 16 {
				copy16(ob, p, lb, int(op.lo))
			} else {
				copy(out[p:], sc.lits[op.lo:op.lo+op.ln])
			}
			p += int(op.ln)
			l := op.l
			switch op.t {
			case opEnd:
			case opTok:
				p = putTok(ob, p, l.tok, int(l.tokIdx[ri]-l.tokBase))
			case opInt:
				p = putIntU(ob, p, l.ints[ri])
			case opStr:
				*(*byte)(unsafe.Add(ob, p)) = '"'
				p = putBytesU(ob, p+1, &l.str, ri)
				*(*byte)(unsafe.Add(ob, p)) = '"'
				p++
			case opDec:
				p = putDecU(ob, p, l.decI[ri], l.decF[ri], int(l.decS[ri]))
			case opList:
				el := l.el
				i0, i1 := int(l.lstart[ri]), int(l.lstart[ri+1])
				need := el.maxLen + 1 + sh.need
				if all := (i1-i0)*(el.maxLen+1) + sh.need; all <= 1<<16 {
					if p+all > len(out) {
						if out, err = growJSON(out, p, all, lim); err != nil {
							v.bufArena = out
							return err
						}
						ob = unsafe.Pointer(unsafe.SliceData(out))
					}
					p = el.putList(ob, p, i0, i1)
					continue
				}
				for i := i0; i < i1; i++ {
					if p+need > len(out) {
						if out, err = growJSON(out, p, need, lim); err != nil {
							v.bufArena = out
							return err
						}
						ob = unsafe.Pointer(unsafe.SliceData(out))
					}
					if i > i0 {
						*(*byte)(unsafe.Add(ob, p)) = ','
						p++
					}
					p = el.renderU(ob, p, i)
				}
			default:
				p = l.renderU(ob, p, ri)
			}
		}
		if p > lim {
			v.bufArena = out
			return ErrLimit
		}
	}
	offs[n] = uint32(p)
	v.bufArena = out
	v.offs, v.data = offs, out[:p:p]
	return nil
}

// appendDoc appends document j (dense index) to dst.
func (sc *shapedCol) appendDoc(dst []byte, j int) []byte {
	out, p, _ := sc.renderDoc(dst[:cap(dst)], len(dst), sc.ids[j], int(sc.rank[j]), 1<<62)
	return out[:p]
}

// renderDoc writes the document of shape s and rank ri at out[p:], growing
// out (to at most lim plus one value) as needed. The value of a scalar
// marker is at the document's rank within its shape, so no per-leaf cursor
// is kept; list elements start at lstart[rank].
func (sc *shapedCol) renderDoc(out []byte, p int, s int64, ri, lim int) ([]byte, int, error) {
	sh := &sc.shapes[s]
	var err error
	if p+sh.need > len(out) {
		if out, err = growJSON(out, p, sh.need, lim); err != nil {
			return out, p, err
		}
	}
	ob := unsafe.Pointer(unsafe.SliceData(out))
	lb := unsafe.Pointer(unsafe.SliceData(sc.lits))
	ops := sc.ops[sh.op0 : sh.op0+sh.nop]
	for k := range ops {
		op := &ops[k]
		if op.ln <= 16 {
			copy16(ob, p, lb, int(op.lo))
		} else {
			copy(out[p:], sc.lits[op.lo:op.lo+op.ln])
		}
		p += int(op.ln)
		l := op.l
		switch op.t {
		case opEnd:
		case opTok:
			p = putTok(ob, p, l.tok, int(l.tokIdx[ri]-l.tokBase))
		case opInt:
			p = putIntU(ob, p, l.ints[ri])
		case opStr:
			*(*byte)(unsafe.Add(ob, p)) = '"'
			p = putBytesU(ob, p+1, &l.str, ri)
			*(*byte)(unsafe.Add(ob, p)) = '"'
			p++
		case opDec:
			p = putDecU(ob, p, l.decI[ri], l.decF[ri], int(l.decS[ri]))
		case opList:
			el := l.el
			i0, i1 := int(l.lstart[ri]), int(l.lstart[ri+1])
			need := el.maxLen + 1 + sh.need
			if all := (i1-i0)*(el.maxLen+1) + sh.need; all <= 1<<16 {
				if p+all > len(out) {
					if out, err = growJSON(out, p, all, lim); err != nil {
						return out, p, err
					}
					ob = unsafe.Pointer(unsafe.SliceData(out))
				}
				p = el.putList(ob, p, i0, i1)
				continue
			}
			for i := i0; i < i1; i++ {
				if p+need > len(out) {
					if out, err = growJSON(out, p, need, lim); err != nil {
						return out, p, err
					}
					ob = unsafe.Pointer(unsafe.SliceData(out))
				}
				if i > i0 {
					*(*byte)(unsafe.Add(ob, p)) = ','
					p++
				}
				p = el.renderU(ob, p, i)
			}
		default:
			p = l.renderU(ob, p, ri)
		}
	}
	if p > lim {
		return out, p, ErrLimit
	}
	return out, p, nil
}
